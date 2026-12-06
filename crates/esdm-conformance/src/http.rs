//! A small blocking JSON client for the api under test.

use anyhow::{Context, Result};
use serde_json::Value;
use std::time::Duration;

pub struct Client {
    agent: ureq::Agent,
    base: String,
}

pub struct Reply {
    pub status: u16,
    pub body: Value,
}

impl Client {
    pub fn new(port: u16) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .into();
        Self { agent, base: format!("http://127.0.0.1:{port}") }
    }

    pub fn get(&self, path: &str) -> Result<Reply> {
        let url = format!("{}/{path}", self.base);
        let response = self.agent.get(&url).call().with_context(|| format!("GET {url}"))?;
        reply(response)
    }

    /// Sends a raw JSON text with extra headers, so a signature covers exactly the bytes sent.
    pub fn post_raw(&self, path: &str, raw: &str, headers: &[(&str, String)]) -> Result<Reply> {
        let url = format!("{}/{path}", self.base);
        let mut request = self.agent.post(&url).header("Content-Type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let response = request.send(raw).with_context(|| format!("POST {url}"))?;
        reply(response)
    }

    /// Sends `body` as JSON; a `None` body is an empty request body, as the oracle sends it.
    pub fn post(&self, path: &str, body: Option<&Value>) -> Result<Reply> {
        let url = format!("{}/{path}", self.base);
        let payload = body.map(Value::to_string).unwrap_or_default();
        let response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .send(payload)
            .with_context(|| format!("POST {url}"))?;
        reply(response)
    }
}

fn reply(mut response: ureq::http::Response<ureq::Body>) -> Result<Reply> {
    let status = response.status().as_u16();
    let text = response.body_mut().read_to_string().context("reading the response body")?;
    Ok(Reply { status, body: parse_body(&text) })
}

/// JSON when it parses, the raw text otherwise, `null` when empty.
pub fn parse_body(text: &str) -> Value {
    if text.trim().is_empty() {
        return Value::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bodies_parse_as_json_text_or_null() {
        assert_eq!(parse_body(r#"{"b":1,"a":2}"#), json!({"b": 1, "a": 2}));
        assert_eq!(parse_body("Internal Server Error"), json!("Internal Server Error"));
        assert_eq!(parse_body("  \n"), Value::Null);
        let keys: Vec<_> = parse_body(r#"{"b":1,"a":2}"#).as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["b", "a"], "response key order is what the record dump shows");
    }
}
