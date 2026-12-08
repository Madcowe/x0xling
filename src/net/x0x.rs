//! x0xd REST API client.
//!
//! Stable integration surface per the x0x skill: REST + SSE on localhost.
//! Gossip payloads are base64 on the wire; `local:` topics stay on the
//! same daemon (never gossipped) and are used for CLI↔interactive IPC.

use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use futures_util::Stream;
use serde::Deserialize;
use serde_json::{Value, json};

/// Gossip topic shared by every x0xling.
pub const X0XLING_TOPIC: &str = "x0xling";
/// Same-daemon topic: CLI → interactive process commands.
pub const LOCAL_CMD_TOPIC: &str = "local:x0xling/cmd";
/// Same-daemon topic: interactive process → CLI responses.
pub const LOCAL_RESP_TOPIC: &str = "local:x0xling/resp";
const MAX_SSE_BUFFER: usize = 1_048_576;

#[derive(Debug, Clone)]
pub struct X0xError(pub String);

impl std::fmt::Display for X0xError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for X0xError {}

impl From<reqwest::Error> for X0xError {
    fn from(e: reqwest::Error) -> Self {
        X0xError(format!("x0xd request failed: {e}"))
    }
}

type Result<T, E = X0xError> = std::result::Result<T, E>;

impl From<std::io::Error> for X0xError {
    fn from(e: std::io::Error) -> Self {
        X0xError(format!("io error: {e}"))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct HealthResponse {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub peers: u64,
    #[serde(default)]
    pub status: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AgentInfo {
    pub agent_id: String,
    #[serde(default)]
    pub machine_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DiscoveredAgent {
    pub agent_id: String,
    #[serde(default)]
    pub machine_id: Option<String>,
    #[serde(default)]
    pub self_name: Option<String>,
}

/// One parsed SSE event from `GET /events`.
#[derive(Debug, Clone)]
pub struct SseEvent {
    pub event_type: String,
    pub data: Value,
}

impl SseEvent {
    /// Decode and authenticate an application gossip payload. x0x verifies
    /// the envelope signature; `from_agent` inside the payload is only a claim.
    pub fn gossip_message(&self) -> Option<crate::protocol::messages::GossipMessage> {
        if self.data.get("verified").and_then(Value::as_bool) != Some(true) {
            return None;
        }
        let sender = self.sender()?;
        let message = crate::protocol::messages::GossipMessage::from_bytes(&self.payload_bytes()?)?;
        (message.from_agent == sender).then_some(message)
    }

    /// For `type: "message"` events: the topic the payload arrived on.
    pub fn topic(&self) -> Option<&str> {
        self.data.get("topic").and_then(Value::as_str)
    }

    /// Decode the base64 `payload` field into raw bytes.
    pub fn payload_bytes(&self) -> Option<Vec<u8>> {
        let encoded = self.data.get("payload").and_then(Value::as_str)?;
        B64.decode(encoded).ok()
    }

    pub fn sender(&self) -> Option<&str> {
        self.data
            .get("sender")
            .or_else(|| self.data.get("origin"))
            .and_then(Value::as_str)
    }
}

/// Client for one x0xd instance.
#[derive(Clone)]
pub struct X0xClient {
    base_url: String,
    token: String,
    client: reqwest::Client,
}

impl X0xClient {
    /// Discover a local x0xd from its platform data directory.
    ///
    /// Looks under `x0x/` or `x0x-{name}/` in the OS data dir. Reads
    /// `api.port` and `api-token`.
    pub fn discover(name: Option<&str>) -> Result<Self> {
        let dir = x0x_data_dir(name)?;
        let port_path = dir.join("api.port");
        let token_path = dir.join("api-token");

        let api = std::fs::read_to_string(&port_path).map_err(|e| {
            X0xError(format!(
                "x0xd daemon not found ({} unreadable: {e}). Start it with: x0x start{}",
                port_path.display(),
                name.map(|n| format!(" --name {n}")).unwrap_or_default()
            ))
        })?;
        let api = api.trim();
        let base_url = if api.starts_with("http://") || api.starts_with("https://") {
            api.to_string()
        } else {
            format!("http://{api}")
        };
        let token = std::fs::read_to_string(&token_path)
            .map_err(|e| {
                X0xError(format!(
                    "api-token unreadable at {}: {e}",
                    token_path.display()
                ))
            })?
            .trim()
            .to_string();

        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            base_url,
            token,
            client,
        })
    }

    fn authed(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{}", self.base_url, path))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(10))
    }

    pub async fn health(&self) -> Result<HealthResponse> {
        let resp = self
            .client
            .get(format!("{}/health", self.base_url))
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        Ok(resp.json::<HealthResponse>().await?)
    }

    pub async fn agent_id(&self) -> Result<AgentInfo> {
        let resp = self
            .authed(reqwest::Method::GET, "/agent")
            .send()
            .await?
            .error_for_status()?;
        Ok(resp.json::<AgentInfo>().await?)
    }

    /// Publish raw bytes to a topic (base64-encoded on the wire).
    pub async fn publish(&self, topic: &str, payload_bytes: &[u8]) -> Result<bool> {
        let body = json!({
            "topic": topic,
            "payload": B64.encode(payload_bytes),
        });
        let resp = self
            .authed(reqwest::Method::POST, "/publish")
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        let value: Value = resp.json().await?;
        Ok(value.get("ok").and_then(Value::as_bool).unwrap_or(true))
    }

    /// Subscribe to `topic`, then stream `GET /events` messages for it.
    ///
    /// The returned stream owns its connection and filters out other topics
    /// plus non-`message` events. It ends when the daemon closes the stream.
    pub async fn subscribe_sse(
        &self,
        topic: &str,
    ) -> Result<Pin<Box<dyn Stream<Item = SseEvent> + Send + 'static>>> {
        let subscribe_body = json!({ "topic": topic });
        self.authed(reqwest::Method::POST, "/subscribe")
            .json(&subscribe_body)
            .send()
            .await?
            .error_for_status()?;

        let resp = self
            .client
            .get(format!("{}/events", self.base_url))
            .bearer_auth(&self.token)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .send()
            .await?
            .error_for_status()?;

        let topic = topic.to_string();
        let byte_stream = resp.bytes_stream();
        let state = SseState {
            inner: Box::pin(byte_stream),
            buffer: Vec::new(),
            topic,
        };
        Ok(Box::pin(futures_util::stream::unfold(
            state,
            |mut state| async move {
                use futures_util::StreamExt;
                loop {
                    // Drain complete lines already buffered.
                    while let Some(newline) = state.buffer.iter().position(|b| *b == b'\n') {
                        let line: Vec<u8> = state.buffer.drain(..=newline).collect();
                        let Ok(line) = String::from_utf8(line) else {
                            continue;
                        };
                        let line = line.trim_end_matches(['\r', '\n']);
                        let topic = state.topic.clone();
                        if let Some(event) = parse_sse_line(line, &topic) {
                            return Some((event, state));
                        }
                    }
                    match state.inner.next().await {
                        Some(Ok(chunk)) => {
                            state.buffer.extend_from_slice(&chunk);
                            if state.buffer.len() > MAX_SSE_BUFFER {
                                // Drop oversized data and resync at the next line boundary.
                                if let Some(pos) = state.buffer.iter().rposition(|b| *b == b'\n') {
                                    state.buffer.drain(..=pos);
                                } else {
                                    state.buffer.clear();
                                }
                            }
                        }
                        Some(Err(_)) | None => return None,
                    }
                }
            },
        )))
    }

    pub async fn discovered_agents(&self) -> Result<Vec<DiscoveredAgent>> {
        let resp = self
            .authed(reqwest::Method::GET, "/agents/discovered")
            .send()
            .await?
            .error_for_status()?;
        let value: Value = resp.json().await?;
        let array = match &value {
            Value::Array(items) => items.clone(),
            Value::Object(map) => map
                .get("agents")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        Ok(array
            .into_iter()
            .filter_map(|item| serde_json::from_value::<DiscoveredAgent>(item).ok())
            .filter(|agent| !agent.agent_id.is_empty())
            .collect())
    }
}

struct SseState {
    inner: Pin<Box<dyn Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    buffer: Vec<u8>,
    topic: String,
}

/// Parse one `data: {...}` line into an event matching `topic`.
fn parse_sse_line(line: &str, topic: &str) -> Option<SseEvent> {
    let payload = line.strip_prefix("data:")?.trim();
    if payload.is_empty() {
        return None;
    }
    let value: Value = serde_json::from_str(payload).ok()?;
    let event_type = value.get("type").and_then(Value::as_str)?.to_string();
    if event_type != "message" {
        return None;
    }
    let data = value.get("data").cloned().unwrap_or(Value::Null);
    if data.get("topic").and_then(Value::as_str) != Some(topic) {
        return None;
    }
    Some(SseEvent { event_type, data })
}

fn x0x_data_dir(name: Option<&str>) -> Result<PathBuf> {
    let base = dirs::data_dir()
        .ok_or_else(|| X0xError("cannot determine data directory; HOME/APPDATA not set".into()))?;
    let dir_name = match name {
        Some(n) if !n.is_empty() => format!("x0x-{n}"),
        _ => "x0x".to_string(),
    };
    Ok(base.join(dir_name))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unverified_and_spoofed_payload_identity() {
        let message = crate::protocol::messages::GossipMessage::new(
            "a".repeat(64),
            crate::protocol::messages::MessageKind::HatchAttempt {},
        );
        let encoded = B64.encode(message.to_bytes().unwrap());
        let event = parse_sse_line(
            &format!(
                r#"data: {{"type":"message","data":{{"topic":"x0xling","payload":"{encoded}","sender":"{}","verified":true}}}}"#,
                "b".repeat(64)
            ),
            "x0xling",
        )
        .unwrap();
        assert!(event.gossip_message().is_none());

        let event = parse_sse_line(
            &format!(
                r#"data: {{"type":"message","data":{{"topic":"x0xling","payload":"{encoded}","sender":"{}","verified":true}}}}"#,
                "a".repeat(64)
            ),
            "x0xling",
        )
        .unwrap();
        assert_eq!(event.gossip_message().unwrap().from_agent, "a".repeat(64));
    }

    #[test]
    fn parses_nested_message_event() {
        let line = r#"data: {"type":"message","data":{"topic":"x0xling","payload":"aGk=","sender":"abc"}}"#;
        let event = parse_sse_line(line, "x0xling").expect("event");
        assert_eq!(event.event_type, "message");
        assert_eq!(event.payload_bytes().unwrap(), b"hi");
        assert_eq!(event.sender(), Some("abc"));
    }

    #[test]
    fn ignores_other_topics_and_types() {
        let other = r#"data: {"type":"message","data":{"topic":"other","payload":""}}"#;
        assert!(parse_sse_line(other, "x0xling").is_none());
        let ping = r#"data: {"type":"system.health_verdict","data":{}}"#;
        assert!(parse_sse_line(ping, "x0xling").is_none());
        assert!(parse_sse_line(": keepalive", "x0xling").is_none());
    }
    #[test]
    fn data_dirs_use_platform_data_directory() {
        let default_dir = x0x_data_dir(None).unwrap();
        let named_dir = x0x_data_dir(Some("local")).unwrap();
        assert!(
            default_dir.ends_with("x0x"),
            "unexpected data dir: {}",
            default_dir.display()
        );
        assert!(
            named_dir.ends_with("x0x-local"),
            "unexpected named data dir: {}",
            named_dir.display()
        );
    }
}
