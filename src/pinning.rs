use connexa::prelude::MultiaddrExt;
use ipld_core::cid::Cid;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use crate::{Error, Ipfs};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

fn default_client() -> reqwest::Client {
    #[cfg(not(target_arch = "wasm32"))]
    {
        static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
        CLIENT.get_or_init(reqwest::Client::new).clone()
    }
    #[cfg(target_arch = "wasm32")]
    {
        reqwest::Client::new()
    }
}

/// Controls which local node addresses are sent as `origins` hints when adding or replacing a pin
/// without explicit `AddOptions::origins`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Origin {
    /// Include both listening and external addresses (useful on private/local networks).
    All,
    /// Include only publicly routable external addresses.
    #[default]
    Public,
}

#[derive(Clone)]
pub struct RemotePinningService {
    ipfs: Ipfs,
    client: reqwest::Client,
    endpoint: String,
    token: String,
    origin: Origin,
    timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Queued,
    Pinning,
    Pinned,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PinObject {
    pub cid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub origins: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub meta: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PinStatus {
    pub requestid: String,
    pub status: Status,
    pub created: String,
    pub pin: PinObject,
    #[serde(default)]
    pub delegates: Vec<String>,
    #[serde(default)]
    pub info: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PinResults {
    pub count: u64,
    pub results: Vec<PinStatus>,
}

#[derive(Debug, Clone, Default)]
pub struct AddOptions {
    pub name: Option<String>,
    pub origins: Vec<String>,
    pub meta: HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct ListQuery {
    pub cids: Vec<Cid>,
    pub name: Option<String>,
    pub status: Vec<Status>,
    pub limit: Option<u32>,
}

impl RemotePinningService {
    pub(crate) fn new(ipfs: Ipfs, endpoint: impl Into<String>, token: impl Into<String>) -> Self {
        let endpoint = endpoint.into().trim_end_matches('/').to_string();
        Self {
            ipfs,
            client: default_client(),
            endpoint,
            token: token.into(),
            origin: Origin::default(),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Sets the per-request HTTP timeout (defaults to 30 seconds).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets which local addresses are advertised as `origins` hints when `AddOptions::origins` is empty.
    pub fn with_origin(mut self, origin: Origin) -> Self {
        self.origin = origin;
        self
    }

    fn pin_url(&self, requestid: &str) -> Result<String, Error> {
        pin_url(&self.endpoint, requestid)
    }

    pub async fn add(&self, cid: Cid, options: AddOptions) -> Result<PinStatus, Error> {
        let body = self.pin_object(cid, options).await;
        let response = self
            .client
            .post(format!("{}/pins", self.endpoint))
            .bearer_auth(&self.token)
            .timeout(self.timeout)
            .json(&body)
            .send()
            .await?;
        parse(response).await
    }

    pub async fn status(&self, requestid: &str) -> Result<PinStatus, Error> {
        let url = self.pin_url(requestid)?;
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .timeout(self.timeout)
            .send()
            .await?;
        parse(response).await
    }

    pub async fn list(&self, query: ListQuery) -> Result<PinResults, Error> {
        let mut request = self
            .client
            .get(format!("{}/pins", self.endpoint))
            .bearer_auth(&self.token)
            .timeout(self.timeout);

        if !query.cids.is_empty() {
            let cids = query
                .cids
                .iter()
                .map(Cid::to_string)
                .collect::<Vec<_>>()
                .join(",");
            request = request.query(&[("cid", cids)]);
        }
        if let Some(name) = query.name {
            request = request.query(&[("name", name)]);
        }
        if !query.status.is_empty() {
            let statuses = query
                .status
                .iter()
                .map(status_str)
                .collect::<Vec<_>>()
                .join(",");
            request = request.query(&[("status", statuses)]);
        }
        if let Some(limit) = query.limit {
            request = request.query(&[("limit", limit.to_string())]);
        }

        let response = request.send().await?;
        parse(response).await
    }

    pub async fn replace(
        &self,
        requestid: &str,
        cid: Cid,
        options: AddOptions,
    ) -> Result<PinStatus, Error> {
        let url = self.pin_url(requestid)?;
        let body = self.pin_object(cid, options).await;
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .timeout(self.timeout)
            .json(&body)
            .send()
            .await?;
        parse(response).await
    }

    pub async fn remove(&self, requestid: &str) -> Result<(), Error> {
        let url = self.pin_url(requestid)?;
        let response = self
            .client
            .delete(url)
            .bearer_auth(&self.token)
            .timeout(self.timeout)
            .send()
            .await?;
        success(response).await.map(|_| ())
    }

    async fn pin_object(&self, cid: Cid, options: AddOptions) -> PinObject {
        let origins = if options.origins.is_empty() {
            self.local_origins().await
        } else {
            options.origins
        };
        PinObject {
            cid: cid.to_string(),
            name: options.name,
            origins,
            meta: options.meta,
        }
    }

    async fn local_origins(&self) -> Vec<String> {
        let peer_id = self.ipfs.keypair().public().to_peer_id();
        let addresses = match self.origin {
            Origin::Public => self
                .ipfs
                .external_addresses()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|addr| addr.is_public())
                .map(|addr| addr.clone().with_p2p(peer_id).unwrap_or(addr))
                .collect::<HashSet<_>>(),
            Origin::All => {
                let (listening, external) = futures::join!(
                    self.ipfs.listening_addresses(),
                    self.ipfs.external_addresses(),
                );
                listening
                    .unwrap_or_default()
                    .into_iter()
                    .chain(external.unwrap_or_default())
                    .map(|addr| addr.clone().with_p2p(peer_id).unwrap_or(addr))
                    .collect::<HashSet<_>>()
            }
        };

        Vec::from_iter(addresses.into_iter().map(|addr| addr.to_string()))
    }
}

fn pin_url(endpoint: &str, requestid: &str) -> Result<String, Error> {
    anyhow::ensure!(
        !requestid.is_empty() && requestid != "." && requestid != "..",
        "invalid pinning request id"
    );
    Ok(format!("{endpoint}/pins/{}", encode_path_segment(requestid)))
}

fn encode_path_segment(segment: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

fn status_str(status: &Status) -> &'static str {
    match status {
        Status::Queued => "queued",
        Status::Pinning => "pinning",
        Status::Pinned => "pinned",
        Status::Failed => "failed",
    }
}

async fn parse<T>(response: reqwest::Response) -> Result<T, Error>
where
    T: for<'de> Deserialize<'de>,
{
    let response = success(response).await?;
    response.json::<T>().await.map_err(Error::from)
}

async fn success(response: reqwest::Response) -> Result<reqwest::Response, Error> {
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status();
    match response.json::<Failure>().await {
        Ok(failure) => Err(anyhow::anyhow!(
            "pinning service error {status}: {}",
            failure.error.reason
        )),
        Err(_) => Err(anyhow::anyhow!("pinning service error {status}")),
    }
}

#[derive(Deserialize)]
struct Failure {
    error: FailureReason,
}

#[derive(Deserialize)]
struct FailureReason {
    reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_pin_status() {
        let json = r#"{
            "requestid": "UniqueIdOfPinRequest",
            "status": "pinned",
            "created": "2020-07-27T17:32:28.276Z",
            "pin": { "cid": "QmCIDToBePinned", "name": "my-pin" },
            "delegates": ["/dnsaddr/pin-service.example.com"]
        }"#;
        let status: PinStatus = serde_json::from_str(json).unwrap();
        assert_eq!(status.requestid, "UniqueIdOfPinRequest");
        assert_eq!(status.status, Status::Pinned);
        assert_eq!(status.pin.cid, "QmCIDToBePinned");
        assert_eq!(status.pin.name.as_deref(), Some("my-pin"));
        assert_eq!(status.delegates, vec!["/dnsaddr/pin-service.example.com"]);
    }

    #[test]
    fn serialize_pin_object_omits_empty() {
        let pin = PinObject {
            cid: "QmFoo".into(),
            name: None,
            origins: vec![],
            meta: HashMap::new(),
        };
        assert_eq!(
            serde_json::to_value(&pin).unwrap(),
            serde_json::json!({ "cid": "QmFoo" })
        );
    }

    #[test]
    fn pin_url_encodes_path_segment_and_rejects_invalid_ids() {
        assert_eq!(
            pin_url("https://pin.example/psa", "req_123-abc.4~").unwrap(),
            "https://pin.example/psa/pins/req_123-abc.4~"
        );
        assert_eq!(
            pin_url("https://pin.example/psa", "../admin?x=1#frag 2%").unwrap(),
            "https://pin.example/psa/pins/..%2Fadmin%3Fx%3D1%23frag%202%25"
        );
        assert!(pin_url("https://pin.example/psa", "").is_err());
        assert!(pin_url("https://pin.example/psa", ".").is_err());
        assert!(pin_url("https://pin.example/psa", "..").is_err());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn timeout_aborts_stalled_pinning_request() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let ipfs = crate::builder::DefaultIpfsBuilder::new()
            .enable_memory_transport()
            .start()
            .await
            .unwrap();

        let service = ipfs
            .remote_pinning(format!("http://{addr}"), "test-token")
            .with_timeout(Duration::from_millis(100))
            .with_origin(Origin::All);

        let err = service.status("req-1").await.unwrap_err();
        assert!(
            err.downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout),
            "expected timeout error, got: {err:#}"
        );

        server.abort();
        ipfs.exit_daemon().await;
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn status_sends_encoded_request_id_and_bearer_auth() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let body = r#"{"requestid":"a/b?c","status":"pinned","created":"2020-07-27T17:32:28.276Z","pin":{"cid":"QmFoo"}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
            req
        });

        let ipfs = crate::builder::DefaultIpfsBuilder::new()
            .enable_memory_transport()
            .start()
            .await
            .unwrap();

        let service = ipfs.remote_pinning(format!("http://{addr}"), "secret-token");
        let status = service.status("a/b?c").await.unwrap();
        assert_eq!(status.status, Status::Pinned);

        let req = server.await.unwrap();
        assert!(
            req.starts_with("GET /pins/a%2Fb%3Fc HTTP/1.1\r\n"),
            "unexpected request line: {req}"
        );
        assert!(
            req.to_ascii_lowercase()
                .contains("authorization: bearer secret-token\r\n"),
            "missing bearer auth header: {req}"
        );

        ipfs.exit_daemon().await;
    }
}
