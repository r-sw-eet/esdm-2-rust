//! The outbound side of the external-systems scenario (proposal 0010 section 5): one HTTP server
//! that stands in for every wired system at `/<system>/<path>`. The first call of a capability
//! answers 500, every later one 200, and the attempts are counted. No real provider is contacted.

use anyhow::{Context, Result};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// The webhook secret the harness signs with and hands to the app as the route's env var.
pub const SECRET: &str = "c4-webhook-secret";

/// One wired call: method, path and the capability it serves.
#[derive(Debug, Clone, PartialEq)]
pub struct Route {
    pub method: String,
    pub path: String,
    pub capability: String,
}

/// What the wiring of a scenario needs from the harness.
#[derive(Debug, Default, Clone)]
pub struct Wiring {
    pub outbound: BTreeMap<String, Vec<Route>>,
    /// Env var names the inbound routes read their secret from.
    pub secrets: Vec<String>,
    /// Route path (without the leading slash) to the header its token travels in.
    pub headers: BTreeMap<String, String>,
}

impl Wiring {
    pub fn load(dir: &Path) -> Result<Self> {
        let mut wiring = Wiring::default();
        for side in ["outbound", "inbound"] {
            let Ok(entries) = std::fs::read_dir(dir.join(side)) else { continue };
            let mut files: Vec<_> = entries.flatten().map(|e| e.path()).collect();
            files.sort();
            for path in files {
                let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                if !(name.ends_with(".yaml") || name.ends_with(".yml")) || name.matches('.').count() > 1 {
                    continue;
                }
                let doc = crate::yaml::parse(&std::fs::read_to_string(&path)?).with_context(|| format!("parsing {}", path.display()))?;
                let system = doc.get("system").and_then(Value::as_str).map_or_else(|| name.split('.').next().unwrap_or_default().to_owned(), str::to_owned);
                if side == "outbound" {
                    let calls = doc.get("calls").and_then(Value::as_object).cloned().unwrap_or_default();
                    let routes = calls
                        .iter()
                        .map(|(capability, call)| Route {
                            method: call.get("method").and_then(Value::as_str).unwrap_or("POST").to_uppercase(),
                            path: call.get("path").and_then(Value::as_str).unwrap_or("/").to_owned(),
                            capability: capability.clone(),
                        })
                        .collect();
                    wiring.outbound.insert(system, routes);
                } else {
                    for route in doc.get("routes").and_then(Value::as_object).into_iter().flat_map(|r| r.values()) {
                        if let Some(env) = route.pointer("/token/env").and_then(Value::as_str) {
                            wiring.secrets.push(env.to_owned());
                        }
                        let header = route.pointer("/token/header").and_then(Value::as_str).unwrap_or("Authorization");
                        let path = route.get("path").and_then(Value::as_str).unwrap_or_default().trim_start_matches('/');
                        wiring.headers.insert(path.to_owned(), header.to_owned());
                    }
                }
            }
        }
        Ok(wiring)
    }

    /// The header a route reads its signature from (`X-Signature` when the route is not wired).
    pub fn signature_header(&self, path: &str) -> &str {
        self.headers.get(path.trim_start_matches('/')).map_or("X-Signature", String::as_str)
    }

    /// The api's environment: each system's base URL on the mock, each route secret.
    pub fn environment(&self, mock_base: &str) -> Vec<(String, String)> {
        let mut env: Vec<(String, String)> = self
            .outbound
            .keys()
            .map(|system| (format!("{}_BASE_URL", env_name(system)), format!("{mock_base}/{system}")))
            .collect();
        env.extend(self.secrets.iter().map(|s| (s.clone(), SECRET.to_owned())));
        env
    }
}

fn env_name(system: &str) -> String {
    system.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' }).collect()
}

/// Lower-case hex HMAC-SHA256 of the raw body: the signature the generated route checks.
pub fn sign(body: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).expect("any key length works");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Default)]
struct Calls {
    /// `(system, capability)` to attempts and the order of the last attempt.
    seen: BTreeMap<(String, String), (u64, u64)>,
    total: u64,
}

pub struct Mock {
    wiring: Wiring,
    calls: Arc<Mutex<Calls>>,
}

impl Mock {
    /// Serves on all interfaces, so the app's container reaches it through the host gateway.
    pub fn start(port: u16, wiring: Wiring) -> Result<Self> {
        let listener = TcpListener::bind(("0.0.0.0", port)).with_context(|| format!("mock port {port} is taken"))?;
        let calls = Arc::new(Mutex::new(Calls::default()));
        let (shared, routes) = (calls.clone(), wiring.outbound.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let _ = serve(stream, &routes, &shared);
            }
        });
        Ok(Self { wiring, calls })
    }

    /// `mock/<system>/calls`: the capability called last and its attempts, as the other runners show it.
    pub fn read(&self, path: &str) -> Value {
        let system = path.trim_start_matches("mock/").split('/').next().unwrap_or_default();
        let calls = self.calls.lock().expect("the mock never panics while holding the lock");
        let last = calls.seen.iter().filter(|((s, _), _)| s == system).max_by_key(|(_, (_, order))| *order);
        match last {
            Some(((_, capability), (attempts, _))) => json!({ "capability": capability, "attempts": attempts }),
            None => json!({ "capability": null, "attempts": 0 }),
        }
    }

    pub fn wiring(&self) -> &Wiring {
        &self.wiring
    }
}

/// The answer to one call to the mock: 500 the first time a capability is called, 200 after.
fn answer(routes: &BTreeMap<String, Vec<Route>>, calls: &Mutex<Calls>, method: &str, path: &str) -> u16 {
    let trimmed = path.split('?').next().unwrap_or_default().trim_start_matches('/');
    let (system, rest) = trimmed.split_once('/').unwrap_or((trimmed, ""));
    let rest = format!("/{rest}");
    let Some(route) = routes.get(system).and_then(|r| r.iter().find(|r| r.method == method && r.path == rest)) else { return 404 };
    let mut calls = calls.lock().expect("the mock never panics while holding the lock");
    calls.total += 1;
    let order = calls.total;
    let entry = calls.seen.entry((system.to_owned(), route.capability.clone())).or_default();
    entry.0 += 1;
    entry.1 = order;
    if entry.0 == 1 { 500 } else { 200 }
}

fn serve(stream: TcpStream, routes: &BTreeMap<String, Vec<Route>>, calls: &Mutex<Calls>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let (method, path) = (parts.next().unwrap_or_default().to_owned(), parts.next().unwrap_or_default().to_owned());
    let mut length = 0usize;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.trim().eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap_or_default();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    let status = answer(routes, calls, &method, &path);
    let text = format!("{{\"status\":{status}}}");
    let mut stream = stream;
    write!(stream, "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}", text.len())?;
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routes() -> BTreeMap<String, Vec<Route>> {
        BTreeMap::from([("postbox".to_owned(), vec![Route { method: "POST".into(), path: "/smtp/email".into(), capability: "send".into() }])])
    }

    #[test]
    fn the_first_call_fails_and_the_retry_succeeds() {
        let calls = Mutex::new(Calls::default());
        // A mock that always answered 200 could not show that the app retries.
        assert_eq!(answer(&routes(), &calls, "POST", "/postbox/smtp/email"), 500);
        assert_eq!(answer(&routes(), &calls, "POST", "/postbox/smtp/email"), 200);
        assert_eq!(answer(&routes(), &calls, "GET", "/postbox/smtp/email"), 404);
        assert_eq!(answer(&routes(), &calls, "POST", "/psp/charges"), 404);
        assert_eq!(calls.lock().unwrap().seen[&("postbox".to_owned(), "send".to_owned())].0, 2);
    }

    #[test]
    fn the_signature_is_lower_case_hex_hmac_sha256() {
        // Computed independently: printf '<body>' | openssl dgst -sha256 -hmac c4-webhook-secret
        let body = br#"{"paymentId":"com-1","amount":49}"#;
        assert_eq!(sign(body), "fb249445a09575a90e5c2d2f407c08debb6a588dbd2bb72aa07938862708bfe4");
        assert_ne!(sign(b"{}"), sign(b"{ }"), "the raw bytes are signed, not a re-serialization");
    }

    #[test]
    fn each_system_gets_its_base_url_on_the_mock() {
        let mut wiring = Wiring { outbound: routes(), secrets: vec!["PSP_WEBHOOK_SECRET".into()], ..Default::default() };
        wiring.outbound.insert("my-psp".into(), Vec::new());
        let env = wiring.environment("http://host.docker.internal:18159");
        assert!(env.contains(&("POSTBOX_BASE_URL".into(), "http://host.docker.internal:18159/postbox".into())));
        assert!(env.contains(&("MY_PSP_BASE_URL".into(), "http://host.docker.internal:18159/my-psp".into())));
        assert!(env.contains(&("PSP_WEBHOOK_SECRET".into(), SECRET.into())));
    }
}
