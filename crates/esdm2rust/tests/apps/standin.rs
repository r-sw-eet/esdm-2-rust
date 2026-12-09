//! An HTTP server whose answers a test scripts, down to where they break.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::kit::{Line, secured};

#[derive(Debug, Clone)]
pub struct Asked {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Asked {
    pub fn header(&self, name: &str) -> &str {
        self.headers.iter().find(|(n, _)| n == name).map_or("", |(_, value)| value)
    }

    pub fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_default()
    }
}

/// What becomes of the connection after the bytes of an answer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum End {
    Whole,
    /// The connection closes although the answer promised more.
    Broken,
    /// The answer promised more, and nothing comes.
    Open,
    /// One more byte every second.
    Dripping,
    /// A heartbeat line of EventSourcingDB every second.
    Beating,
    /// The connection closes 20 ms later.
    Short,
}

#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
    pub end: End,
    pub after: std::time::Duration,
    /// Bytes to send instead of an HTTP answer.
    raw: Option<&'static str>,
}

impl Reply {
    pub fn new(status: u16, body: impl ToString) -> Self {
        Self { status, headers: vec![("server".to_owned(), "EventSourcingDB/1.3.0".to_owned())], body: body.to_string(), end: End::Whole, after: std::time::Duration::ZERO, raw: None }
    }

    /// Nothing at all, and the connection stays open or closes.
    pub fn none(end: End) -> Self {
        Self { raw: Some(""), end, ..Self::new(0, "") }
    }

    pub fn raw(text: &'static str) -> Self {
        Self { raw: Some(text), end: End::Broken, ..Self::new(0, "") }
    }

    pub fn ends(self, end: End) -> Self {
        Self { end, ..self }
    }

    pub fn without_headers(self) -> Self {
        Self { headers: Vec::new(), ..self }
    }

    pub fn late(self, after: std::time::Duration) -> Self {
        Self { after, ..self }
    }
}

/// The answer of EventSourcingDB to a token it takes.
pub fn verified() -> Reply {
    Reply::new(200, item("event", &json!({ "specversion": "1.0", "type": "io.eventsourcingdb.api.token-verified", "data": {} })))
}

/// One line of an answer of the v2 API.
pub fn item(ty: &str, data: &Value) -> String {
    format!("{}\n", json!({ "type": ty, "data": data }))
}

/// The last line of every answer of the v2 API that has an end; without it the answer was cut.
pub fn end() -> String {
    item("end", &json!({}))
}

/// What the v2 API says of a request it does not carry out: 200, the error as an item.
pub fn refused(code: &str, description: &str) -> Reply {
    let error = json!({ "code": format!("https://docs.eventsourcingdb.io/errors/{code}"), "description": description, "details": {} });
    Reply::new(200, item("error", &error) + &end())
}

/// The answer by which the client learns that the server has the v2 API.
fn pong() -> Reply {
    Reply::new(200, item("event", &json!({
        "specversion": "1.0", "id": "01a2532c-f923-72d8-bc8e-75082bad53ae", "source": "https://www.eventsourcingdb.io", "type": "io.eventsourcingdb.api.ping-received",
        "subject": "/api/v2/system/ping", "time": "2026-01-01T00:00:00Z", "datacontenttype": "application/json", "data": { "message": "My God, it's full of stars." },
    })))
}

/// As EventSourcingDB 1.3: the client asks once for the v2 API and finds it.
fn with_v2(answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> impl Fn(&Asked) -> Reply + Send + Sync + 'static {
    move |asked| if asked.path == "/api/v2/system/ping" { pong() } else { answer(asked) }
}

type Answer = Arc<dyn Fn(&Asked) -> Reply + Send + Sync>;

#[derive(Clone)]
pub struct StandIn {
    pub url: String,
    asked: Arc<Mutex<Vec<Asked>>>,
}

impl StandIn {
    pub async fn new(answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> Self {
        Self::over(None, with_v2(answer)).await
    }

    /// Over TLS with the certificate the apps trust (``) or the one of `other-`.
    pub async fn with_tls(from: &'static str, answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> Self {
        Self::over(Some(from), with_v2(answer)).await
    }

    async fn over(tls: Option<&'static str>, answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> Self {
        Self::behind(tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port"), tls, answer)
    }

    /// Behind a port the test opened itself.
    pub fn at(listener: tokio::net::TcpListener, tls: Option<&'static str>, answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> Self {
        Self::behind(listener, tls, with_v2(answer))
    }

    fn behind(listener: tokio::net::TcpListener, tls: Option<&'static str>, answer: impl Fn(&Asked) -> Reply + Send + Sync + 'static) -> Self {
        let address = listener.local_addr().expect("an address");
        let asked = Arc::<Mutex<Vec<Asked>>>::default();
        let (noted, answer) = (asked.clone(), Arc::new(answer) as Answer);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (noted, answer) = (noted.clone(), answer.clone());
                tokio::spawn(async move {
                    let line: Option<Line> = match tls {
                        Some(from) => secured(client, from).await,
                        None => Some(Box::new(client)),
                    };
                    if let Some(line) = line {
                        serve(line, &noted, &answer).await;
                    }
                });
            }
        });
        Self { url: format!("{}://{address}", if tls.is_some() { "https" } else { "http" }), asked }
    }

    pub fn asked(&self) -> Vec<Asked> {
        self.asked.lock().expect("the requests").clone()
    }
}

async fn serve(mut line: Line, noted: &Mutex<Vec<Asked>>, answer: &Answer) {
    let mut read = Vec::new();
    let mut first = [0; 1];
    if line.read_exact(&mut first).await.is_ok() && first[0] == 0x16 {
        // A client that speaks TLS to a server that does not, or not its version of it.
        let told = answer(&Asked { method: "TLS".to_owned(), path: String::new(), headers: Vec::new(), body: String::new() });
        let _ = line.write_all(told.raw.unwrap_or("HTTP/1.1 400 Bad Request\r\n\r\n").as_bytes()).await;
        return;
    }
    read.extend(first);
    while let Some(asked) = request(&mut line, &mut read).await {
        let reply = answer(&asked);
        noted.lock().expect("the requests").push(asked);
        tokio::time::sleep(reply.after).await;
        let mut text = match reply.raw {
            Some(raw) => raw.to_owned(),
            None => {
                let promised = reply.body.len() + if reply.end == End::Whole { 0 } else { 100_000_000 };
                let headers: String = reply.headers.iter().map(|(name, value)| format!("{name}: {value}\r\n")).collect();
                format!("HTTP/1.1 {} Told\r\n{headers}content-length: {promised}\r\n\r\n", reply.status)
            }
        };
        text.push_str(&reply.body);
        if line.write_all(text.as_bytes()).await.is_err() || line.flush().await.is_err() {
            return;
        }
        match reply.end {
            End::Whole => {}
            End::Broken => return,
            End::Short => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                return;
            }
            End::Open => std::future::pending().await,
            End::Beating => loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                if line.write_all(item("heartbeat", &json!({})).as_bytes()).await.is_err() || line.flush().await.is_err() {
                    return;
                }
            },
            End::Dripping => loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                if line.write_all(b" ").await.is_err() || line.flush().await.is_err() {
                    return;
                }
            },
        }
    }
}

async fn request(line: &mut Line, read: &mut Vec<u8>) -> Option<Asked> {
    let mut more = async |read: &mut Vec<u8>| -> Option<()> {
        let mut buffer = [0; 16_384];
        let size = line.read(&mut buffer).await.ok().filter(|size| *size > 0)?;
        read.extend_from_slice(&buffer[..size]);
        Some(())
    };
    let end = loop {
        match read.windows(4).position(|w| w == b"\r\n\r\n") {
            Some(end) => break end,
            None => more(read).await?,
        }
    };
    let head = String::from_utf8_lossy(&read[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let (method, path) = lines.next()?.split_once(' ')?;
    let headers: Vec<(String, String)> = lines.filter_map(|l| l.split_once(": ")).map(|(name, value)| (name.to_lowercase(), value.to_owned())).collect();
    let length: usize = headers.iter().find(|(name, _)| name == "content-length").and_then(|(_, value)| value.parse().ok()).unwrap_or_default();
    while read.len() < end + 4 + length {
        more(read).await?;
    }
    let body = String::from_utf8_lossy(&read[end + 4..end + 4 + length]).into_owned();
    read.drain(..end + 4 + length);
    Some(Asked { method: method.to_owned(), path: path.split(' ').next()?.to_owned(), headers, body })
}
