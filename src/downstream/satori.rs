//! Satori 下游客户端。
//!
//! # 两个 LLBot 特有的硬要求（不做就完全连不上）
//!
//! 1. **HTTP 请求必须带 `Satori-Platform` 与 `Satori-User-ID` 两个头**
//!    （后者是机器人 QQ 号）。缺任一个都会被拒。
//! 2. **WS 连上后必须先发鉴权包** `{"op": 3}`，否则收不到任何事件。
//!
//! # 消息编码
//!
//! Satori 线上用 **snake_case**，`Channel.Type` 是**数字**（TEXT=0）。
//! 这些差异由上游的 Satori 适配器负责翻译；本模块只保证：
//! - HTTP 调用按 `/v1/{action}` 投递、带齐两个头
//! - WS 事件原样交给 `sink`（翻译在上游做）
//!
//! # 为什么这里不做事件翻译
//!
//! 与 OneBot/Milky 下游不同，Satori 的事件结构与 OneBot 差异过大（`Channel.Type`
//! 是数字、字段 snake_case、消息段模型不同）。在 Connect 侧再实现一遍翻译会与
//! NyaNyaBot 的 Satori 适配器重复，且两处容易漂移。
//!
//! 当前实现把 Satori 原始事件透传给上游 —— 这要求上游有对应翻译能力。
//! 若上游按「只认 OneBot 形状」设计，则此处需要补一个翻译层（见遗留项）。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tracing::{debug, info, warn};

use super::{Downstream, DownstreamKind, EventSink};

/// 单次 HTTP 调用超时。
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Satori 下游。
///
/// `endpoint` 形如 `http://127.0.0.1:5600`；WS 事件地址派生出
/// `ws://127.0.0.1:5600/v1/events`。
pub struct SatoriDownstream {
    endpoint: String,
    /// `Satori-Platform` 头的值，通常是实现名（如 `LLBot`）。
    platform: String,
    /// `Satori-User-ID` 头的值，即机器人 QQ 号。
    user_id: i64,
    access_token: String,
    self_id: Arc<Mutex<Option<i64>>>,
    backoff_start: u64,
    backoff_max: u64,
}

impl SatoriDownstream {
    pub fn new(
        endpoint: impl Into<String>,
        platform: impl Into<String>,
        user_id: i64,
        access_token: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            platform: platform.into(),
            user_id,
            access_token: access_token.into(),
            self_id: Arc::new(Mutex::new(if user_id != 0 { Some(user_id) } else { None })),
            backoff_start: 1,
            backoff_max: 60,
        }
    }

    fn ws_url(&self) -> Result<String> {
        let base = self.endpoint.trim_end_matches('/');
        let rest = base
            .strip_prefix("http://")
            .or_else(|| base.strip_prefix("https://"))
            .context("satori: endpoint must start with http:// or https://")?;
        Ok(format!("ws://{rest}/v1/events"))
    }

    /// 启动 WS 事件循环（含重连与鉴权包）。
    pub fn spawn(self: Arc<Self>, sink: EventSink) -> Result<tokio::task::JoinHandle<()>> {
        let ws_url = self.ws_url()?;
        Ok(tokio::spawn(async move {
            let start = self.backoff_start.max(1);
            let max = self.backoff_max.max(start);
            let mut backoff = start;
            loop {
                if let Err(err) = self.run_ws(&ws_url, sink.clone()).await {
                    warn!(error = %err, "satori downstream: ws ended");
                }
                let delay = jitter(backoff);
                debug!(secs = delay, "satori downstream: reconnecting ws");
                tokio::time::sleep(Duration::from_secs(delay)).await;
                backoff = (backoff * 2).min(max);
            }
        }))
    }

    async fn run_ws(&self, ws_url: &str, sink: EventSink) -> Result<()> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = ws_url.into_client_request().context("satori: bad ws url")?;
        if !self.access_token.is_empty() {
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", self.access_token)
                    .parse()
                    .context("satori: bad token header")?,
            );
        }
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .context("satori: ws connect")?;

        // 必须的第一步：鉴权包。不发就收不到任何事件。
        socket
            .send(tokio_tungstenite::tungstenite::Message::Text(
                json!({"op": 3}).to_string().into(),
            ))
            .await
            .context("satori: send identify")?;
        info!(url = %ws_url, "satori downstream: ws connected and identified");

        while let Some(frame) = socket.next().await {
            let Ok(frame) = frame else { break };
            let text = match frame {
                tokio_tungstenite::tungstenite::Message::Text(t) => t,
                _ => continue,
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            // 心跳/响应类帧（op != 0）不当作事件
            let op = value.get("op").and_then(Value::as_i64).unwrap_or(0);
            if op != 0 {
                continue;
            }
            if let Some(body) = value.get("body") {
                // 必须翻译成 OneBot 形状：上游只认 OneBot，且 `raw_message`（CQ 码）
                // 是 `query` 插件命令匹配的硬依赖。未识别的类型明确丢弃，
                // 不向上游伪造语义错误的事件。
                if let Some(onebot) = super::satori_translate::event_to_onebot(body) {
                    if let Some(id) = onebot.get("self_id").and_then(Value::as_i64) {
                        *self.self_id.lock().expect("self_id mutex") = Some(id);
                    }
                    sink(onebot);
                } else {
                    let kind = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
                    debug!(kind, "satori downstream: 未识别的事件类型，已丢弃");
                }
            }
        }
        Ok(())
    }

    /// 极简 HTTP/1.1 POST，带 Satori 必需的两个头。
    async fn http_post(&self, action: &str, params: Value) -> Result<Value> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let base = self.endpoint.trim_end_matches('/');
        let hostport = base
            .strip_prefix("http://")
            .context("satori: only plain http:// endpoint is supported (TLS via reverse proxy)")?;
        let url_path = format!("/v1/{action}");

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
            "POST {url_path} HTTP/1.1\r\nHost: {hostport}\r\n{auth}Satori-Platform: {}\r\nSatori-User-ID: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.platform,
            self.user_id,
            body.len()
        );

        let fut = async {
            let mut stream = tokio::net::TcpStream::connect(hostport)
                .await
                .with_context(|| format!("satori: connect {hostport}"))?;
            stream.write_all(req.as_bytes()).await.context("satori: write")?;
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.context("satori: read")?;
            Ok::<Vec<u8>, anyhow::Error>(buf)
        };

        let raw = tokio::time::timeout(HTTP_TIMEOUT, fut)
            .await
            .map_err(|_| anyhow::anyhow!("satori: '{action}' timed out"))??;

        parse_http_json(&raw)
    }
}

#[async_trait]
impl Downstream for SatoriDownstream {
    fn kind(&self) -> DownstreamKind {
        DownstreamKind::Satori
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

fn parse_http_json(raw: &[u8]) -> Result<Value> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .context("satori: malformed http response")?;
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
            "msg": format!("satori returned HTTP {status}"),
        }));
    }

    serde_json::from_slice::<Value>(body).context("satori: body is not JSON")
}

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
    fn ws_url_is_derived() {
        let d = SatoriDownstream::new("http://127.0.0.1:5600", "LLBot", 12345, "");
        assert_eq!(d.ws_url().unwrap(), "ws://127.0.0.1:5600/v1/events");
    }

    #[test]
    fn user_id_seeds_bot_ids() {
        // Satori 的 bot 号是配置里给定的，不必等事件
        let d = SatoriDownstream::new("http://127.0.0.1:5600", "LLBot", 12345, "");
        assert_eq!(d.bot_ids(), vec![12345]);
    }

    #[test]
    fn zero_user_id_means_unknown() {
        let d = SatoriDownstream::new("http://127.0.0.1:5600", "LLBot", 0, "");
        assert!(d.bot_ids().is_empty());
    }

    #[test]
    fn parses_200_json() {
        let raw = b"HTTP/1.1 200 OK\r\n\r\n{\"id\":1}";
        assert_eq!(parse_http_json(raw).unwrap()["id"], 1);
    }

    #[test]
    fn non_200_becomes_failed() {
        let v = parse_http_json(b"HTTP/1.1 403 Forbidden\r\n\r\n").unwrap();
        assert_eq!(v["retcode"], -403);
    }

    #[test]
    fn kind_is_satori() {
        let d = SatoriDownstream::new("http://x", "p", 1, "");
        assert_eq!(d.kind(), DownstreamKind::Satori);
    }

    #[tokio::test]
    async fn https_endpoint_rejected() {
        let d = SatoriDownstream::new("https://x", "p", 1, "");
        assert!(d.call(0, "friend.list", Value::Null).await.is_err());
    }
}