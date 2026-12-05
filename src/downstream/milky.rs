//! Milky 下游客户端。
//!
//! # 与 OneBot 的三个关键差异（务必牢记）
//!
//! 1. **WS 只能收事件，不能调 API**。所有 API 调用必须走 HTTP `POST /api/{action}`。
//!    这和 OneBot「WS 能双向」根本不同，不能照抄 OneBot 的实现。
//! 2. **业务失败也是 HTTP 200**，必须看 `retcode`（0 成功，负数为错误）。
//! 3. **响应有外层包裹**（如 `{"group":{...}}`），与 action 相关，原样透传即可。
//!
//! # HTTP 实现
//!
//! 这里手写了一个极简 HTTP/1.1 POST，只用 `tokio::net::TcpStream`，**不引入
//! hyper 全家桶**。代价：只支持明文 `http://`（Milky 通常部署在本机/内网）。
//! 需要 TLS 时由反向代理终止，与 OneBot 传输层的处理方式一致。
//!
//! # 事件 WS
//!
//! `ws://{host}:{port}/event` 持续接收事件；WS 断开即重连（退避 1→60s ±20%）。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::Value;
use tracing::{debug, info, warn};

use super::{Downstream, DownstreamKind, EventSink};

/// 单次 HTTP 调用超时。
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Milky 下游。
///
/// `endpoint` 形如 `http://127.0.0.1:3010`；WS 事件地址由它派生为
/// `ws://127.0.0.1:3010/event`。
pub struct MilkyDownstream {
    endpoint: String,
    access_token: String,
    self_id: Arc<Mutex<Option<i64>>>,
    backoff_start: u64,
    backoff_max: u64,
}

impl MilkyDownstream {
    pub fn new(endpoint: impl Into<String>, access_token: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            access_token: access_token.into(),
            self_id: Arc::new(Mutex::new(None)),
            backoff_start: 1,
            backoff_max: 60,
        }
    }

    /// 从 `http://host:port` 派生 WS 事件地址。
    fn ws_url(&self) -> Result<String> {
        let base = self.endpoint.trim_end_matches('/');
        let rest = base
            .strip_prefix("http://")
            .or_else(|| base.strip_prefix("https://"))
            .context("milky: endpoint must start with http:// or https://")?;
        Ok(format!("ws://{rest}/event"))
    }

    /// 启动 WS 事件循环（含重连）。
    pub fn spawn(self: Arc<Self>, sink: EventSink) -> Result<tokio::task::JoinHandle<()>> {
        let ws_url = self.ws_url()?;
        Ok(tokio::spawn(async move {
            let start = self.backoff_start.max(1);
            let max = self.backoff_max.max(start);
            let mut backoff = start;
            loop {
                if let Err(err) = self.run_ws(&ws_url, sink.clone()).await {
                    warn!(error = %err, "milky downstream: ws ended");
                }
                let delay = jitter(backoff);
                debug!(secs = delay, "milky downstream: reconnecting ws");
                tokio::time::sleep(Duration::from_secs(delay)).await;
                backoff = (backoff * 2).min(max);
            }
        }))
    }

    async fn run_ws(&self, ws_url: &str, sink: EventSink) -> Result<()> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = ws_url.into_client_request().context("milky: bad ws url")?;
        if !self.access_token.is_empty() {
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", self.access_token)
                    .parse()
                    .context("milky: bad token header")?,
            );
        }
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .context("milky: ws connect")?;
        info!(url = %ws_url, "milky downstream: ws connected");

        while let Some(frame) = socket.next().await {
            let Ok(frame) = frame else { break };
            let text = match frame {
                tokio_tungstenite::tungstenite::Message::Text(t) => t,
                _ => continue,
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if let Some(id) = value.get("self_id").and_then(|v| v.as_i64()) {
                *self.self_id.lock().expect("self_id mutex") = Some(id);
            }
            sink(value);
        }
        Ok(())
    }

    /// 极简 HTTP/1.1 POST，返回响应体。
    async fn http_post(&self, action: &str, params: Value) -> Result<Value> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let base = self.endpoint.trim_end_matches('/');
        let hostport = base
            .strip_prefix("http://")
            .context("milky: only plain http:// endpoint is supported (TLS via reverse proxy)")?;
        let url_path = format!("/api/{action}");

        let body = if params.is_null() {
            "{}".to_string()
        } else {
            params.to_string()
        };

        let mut auth = String::new();
        if !self.access_token.is_empty() {
            auth = format!("Authorization: Bearer {}\r\n", self.access_token);
        }
        let req = format!(
            "POST {url_path} HTTP/1.1\r\nHost: {hostport}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );

        let fut = async {
            let mut stream = tokio::net::TcpStream::connect(hostport)
                .await
                .with_context(|| format!("milky: connect {hostport}"))?;
            stream.write_all(req.as_bytes()).await.context("milky: write")?;
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.context("milky: read")?;
            Ok::<Vec<u8>, anyhow::Error>(buf)
        };

        let raw = tokio::time::timeout(HTTP_TIMEOUT, fut)
            .await
            .map_err(|_| anyhow::anyhow!("milky: '{action}' timed out"))??;

        parse_http_json(&raw)
    }
}

#[async_trait]
impl Downstream for MilkyDownstream {
    fn kind(&self) -> DownstreamKind {
        DownstreamKind::Milky
    }

    fn bot_ids(&self) -> Vec<i64> {
        self.self_id
            .lock()
            .expect("self_id mutex")
            .into_iter()
            .collect()
    }

    async fn call(&self, _self_id: i64, action: &str, params: Value) -> Result<Value> {
        self.http_post(action, params).await
    }
}

/// 从原始 HTTP 响应中取出状态码与 JSON 体，归一化成 Milky 语义。
///
/// 非 200 → 传输/协议层失败（`status:failed` 且负 retcode）；200 → 原样透出。
fn parse_http_json(raw: &[u8]) -> Result<Value> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .context("milky: malformed http response")?;
    let head = String::from_utf8_lossy(&raw[..sep]);
    let body = &raw[sep + 4..];

    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    if status != 200 {
        return Ok(serde_json::json!({
            "status": "failed",
            "retcode": -(status as i64),
            "msg": format!("milky returned HTTP {status}"),
        }));
    }

    serde_json::from_slice::<Value>(body).context("milky: body is not JSON")
}

/// ±20% 抖动。
fn jitter(secs: u64) -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let span = secs / 5;
    if span == 0 {
        return secs.max(1);
    }
    (secs - span + nanos % (span * 2 + 1)).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_url_is_derived_from_http_endpoint() {
        let d = MilkyDownstream::new("http://127.0.0.1:3010", "");
        assert_eq!(d.ws_url().unwrap(), "ws://127.0.0.1:3010/event");
        let d2 = MilkyDownstream::new("http://127.0.0.1:3010/", "");
        assert_eq!(d2.ws_url().unwrap(), "ws://127.0.0.1:3010/event");
    }

    #[test]
    fn ws_url_rejects_non_http_endpoint() {
        let d = MilkyDownstream::new("ftp://x", "");
        assert!(d.ws_url().is_err());
    }

    #[test]
    fn parses_200_json_body() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"status\":\"ok\",\"retcode\":0,\"data\":{\"group\":{\"id\":1}}}";
        let v = parse_http_json(raw).unwrap();
        assert_eq!(v["retcode"], 0);
        assert_eq!(v["data"]["group"]["id"], 1);
    }

    #[test]
    fn non_200_becomes_failed() {
        let raw = b"HTTP/1.1 401 Unauthorized\r\n\r\n";
        let v = parse_http_json(raw).unwrap();
        assert_eq!(v["status"], "failed");
        assert_eq!(v["retcode"], -401);
    }

    #[test]
    fn malformed_response_is_error() {
        assert!(parse_http_json(b"garbage").is_err());
    }

    #[tokio::test]
    async fn https_endpoint_is_rejected_for_http_post() {
        // 只支持明文 http://，https 需要反代
        let d = MilkyDownstream::new("https://x", "");
        let err = d.call(0, "get_login_info", Value::Null).await;
        assert!(err.is_err());
    }

    #[test]
    fn starts_with_no_bots() {
        let d = MilkyDownstream::new("http://127.0.0.1:3010", "");
        assert!(d.bot_ids().is_empty());
        assert_eq!(d.kind(), DownstreamKind::Milky);
    }
}