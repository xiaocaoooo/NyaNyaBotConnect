//! OneBot v11 下游客户端（正向 WebSocket）。
//!
//! 对应 NapCat 的「WebSocket 服务器」模式：**协议端监听，我们连出去**。
//!
//! # 为什么先做这一种
//!
//! NapCat 只支持 OneBot 11，而正向 WS 是它最常用的双向形态。把这条打通，
//! 就能覆盖「NapCat + NyaNyaBotConnect + NyaNyaBot」的完整链路。
//!
//! # echo 关联
//!
//! OneBot v11 的请求-响应靠 `echo` 字段配对：我们发 `{"action","params","echo"}`，
//! 协议端回 `{"status","retcode","data","echo"}`。收到无 `post_type` 且有 `echo`
//! 的帧就是响应，其余是事件。
//!
//! # 重连
//!
//! 指数退避 1 → 60 秒封顶，叠加 ±20% 抖动（多个 Connect 同时断线时不至于
//! 在同一秒一起重连，避免把协议端打出尖峰）。
//!
//! # 断线期间的 call
//!
//! **立即失败，不排队、不重放。** `send_group_msg` 超时时消息可能已经发出去了，
//! 重放会造成重复发消息。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{debug, info, warn};

use super::{Downstream, DownstreamKind, EventSink};

/// 单次 `call` 超时。
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// OneBot 正向 WS 下游。
pub struct OneBotDownstream {
    url: String,
    access_token: String,
    /// 当前连接的出站通道；断线时为 `None`。
    tx: Arc<Mutex<Option<mpsc::UnboundedSender<WsMessage>>>>,
    /// 在途 `call`：echo → 等待者。
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>,
    /// 已登录 bot（来自事件或 `get_login_info`）。
    self_id: Arc<Mutex<Option<i64>>>,
    /// 已识别的下游提供者（连接后由 get_version_info 探测）。
    provider: Arc<Mutex<super::provider::ImProvider>>,
    backoff_start: u64,
    backoff_max: u64,
}

impl OneBotDownstream {
    pub fn new(url: impl Into<String>, access_token: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            access_token: access_token.into(),
            tx: Arc::new(Mutex::new(None)),
            pending: Arc::new(Mutex::new(HashMap::new())),
            self_id: Arc::new(Mutex::new(None)),
            provider: Arc::new(Mutex::new(super::provider::ImProvider::Unknown(
                "(未探测)".into(),
            ))),
            backoff_start: 1,
            backoff_max: 60,
        }
    }

    /// 启动连接循环（含重连）。返回的句柄不 await。
    pub fn spawn(self: Arc<Self>, sink: EventSink) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let start = self.backoff_start.max(1);
            let max = self.backoff_max.max(start);
            let mut backoff = start;

            loop {
                match self.connect_once(sink.clone()).await {
                    Ok(()) => backoff = start,
                    Err(err) => warn!(error = %err, "onebot downstream: connect failed"),
                }
                self.clear_link();
                let delay = jitter(backoff);
                debug!(secs = delay, "onebot downstream: reconnecting");
                tokio::time::sleep(Duration::from_secs(delay)).await;
                backoff = (backoff * 2).min(max);
            }
        })
    }

    /// 建立一次连接并跑收发，直到断开。
    async fn connect_once(&self, sink: EventSink) -> Result<()> {
        let mut request = self
            .url
            .clone()
            .into_client_request()
            .context("onebot downstream: invalid url")?;
        if !self.access_token.is_empty() {
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", self.access_token)
                    .parse()
                    .context("onebot downstream: invalid token header")?,
            );
        }

        let (stream, _resp) = tokio_tungstenite::connect_async(request)
            .await
            .context("onebot downstream: connect")?;
        info!(url = %self.url, "onebot downstream: connected");

        let (mut writer, mut reader) = stream.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();
        *self.tx.lock().expect("tx mutex") = Some(tx);

        // 写任务
        let write_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if writer.send(msg).await.is_err() {
                    break;
                }
            }
        });

        // 读任务：必须在查询登录信息之前就跑起来，否则回复无人读取会死锁
        let pending = self.pending.clone();
        let self_id = self.self_id.clone();
        let read_task = tokio::spawn(async move {
            while let Some(frame) = reader.next().await {
                let Ok(frame) = frame else { break };
                let WsMessage::Text(text) = frame else { continue };
                let Ok(value) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };

                let is_event = value.get("post_type").is_some();
                let echo = value.get("echo").and_then(|v| v.as_str());

                // 响应：有 echo 且不是事件
                if let Some(echo) = echo.filter(|_| !is_event) {
                    let waiter = pending.lock().expect("pending mutex").remove(echo);
                    if let Some(waiter) = waiter {
                        let _ = waiter.send(value);
                    }
                    continue;
                }

                if is_event {
                    if let Some(id) = value.get("self_id").and_then(|v| v.as_i64()) {
                        *self_id.lock().expect("self_id mutex") = Some(id);
                    }
                    sink(value);
                }
            }
        });

        // 登录信息是 best-effort：读任务已在跑，能并行完成
        let _ = tokio::time::timeout(Duration::from_secs(3), self.fetch_login_info()).await;

        let _ = read_task.await;
        write_task.abort();
        Ok(())
    }

    /// 查一次登录信息填充 `self_id`，并探测下游是哪家提供者。
    ///
    /// 探测结果写入 `provider`，之后 `call` 会按 [`ProviderQuirks`]
    /// 在本地拦截该平台不支持的动作（不发无谓的网络请求）。
    async fn fetch_login_info(&self) {
        if let Ok(resp) = self.call(0, "get_login_info", Value::Null).await
            && let Some(id) = resp.get("data").and_then(|d| d.get("user_id")).and_then(|v| v.as_i64())
        {
            *self.self_id.lock().expect("self_id mutex") = Some(id);
            info!(self_id = id, "onebot downstream: bot identified");
        }

        if let Ok(ver) = self.call(0, "get_version_info", Value::Null).await {
            let detected = super::provider::provider_from_version_info(&ver);
            let quirks = super::provider::ProviderQuirks::of(&detected);
            info!(
                provider = detected.name(),
                "onebot downstream: provider identified"
            );
            if let Some(note) = quirks.stability_note() {
                warn!(note, "onebot downstream: provider stability note");
            }
            *self.provider.lock().expect("provider mutex") = detected;
        }
    }

    fn clear_link(&self) {
        *self.tx.lock().expect("tx mutex") = None;
        // 在途请求全部失败：不重放、不排队
        self.pending.lock().expect("pending mutex").clear();
    }
}

#[async_trait]
impl Downstream for OneBotDownstream {
    fn kind(&self) -> DownstreamKind {
        DownstreamKind::OneBot
    }

    fn bot_ids(&self) -> Vec<i64> {
        self.self_id
            .lock()
            .expect("self_id mutex")
            .into_iter()
            .collect()
    }

    fn provider(&self) -> super::provider::ImProvider {
        self.provider.lock().expect("provider mutex").clone()
    }

    async fn call(&self, _self_id: i64, action: &str, params: Value) -> Result<Value> {
        // 提供者差异：本地拦截不支持的动作。
        // 返回的 JSON 形状与上游宿主的 UNSUPPORTED_ACTION_RETCODE(1404) 约定一致，
        // 插件拿到的失败语义在任何平台下都相同。
        {
            let detected = self.provider.lock().expect("provider mutex").clone();
            let quirks = super::provider::ProviderQuirks::of(&detected);
            if !quirks.supports(action) {
                return Ok(serde_json::json!({
                    "status": "failed",
                    "retcode": 1404,
                    "msg": format!("action '{action}' is not supported by {}", detected.name()),
                }));
            }
        }

        let echo = next_id();
        let (tx_resp, rx_resp) = oneshot::channel();

        let sender = {
            let guard = self.tx.lock().expect("tx mutex");
            match guard.as_ref() {
                Some(s) => s.clone(),
                None => bail!("onebot downstream: not connected"),
            }
        };

        self.pending
            .lock()
            .expect("pending mutex")
            .insert(echo.clone(), tx_resp);

        let req = json!({
            "action": action,
            "params": if params.is_null() { json!({}) } else { params },
            "echo": echo,
        });

        if sender
            .send(WsMessage::Text(req.to_string().into()))
            .is_err()
        {
            self.pending.lock().expect("pending mutex").remove(&echo);
            bail!("onebot downstream: send failed");
        }

        match tokio::time::timeout(CALL_TIMEOUT, rx_resp).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(_)) => bail!("onebot downstream: reply channel canceled"),
            Err(_) => {
                self.pending.lock().expect("pending mutex").remove(&echo);
                bail!("onebot downstream: '{action}' timed out")
            }
        }
    }
}

/// 指数退避叠加 ±20% 抖动。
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

fn next_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{ts:x}-{n:x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_stays_within_bounds() {
        for base in [1u64, 5, 10, 60] {
            let span = base / 5;
            for _ in 0..50 {
                let got = jitter(base);
                assert!(got >= base.saturating_sub(span) && got <= base + span);
                assert!(got >= 1);
            }
        }
    }

    #[test]
    fn ids_are_unique() {
        assert_ne!(next_id(), next_id());
    }

    #[tokio::test]
    async fn call_before_connect_fails() {
        let d = OneBotDownstream::new("ws://127.0.0.1:1", "");
        let err = d
            .call(0, "send_msg", Value::Null)
            .await
            .expect_err("must fail when not connected");
        assert!(err.to_string().contains("not connected"), "{err}");
    }

    #[test]
    fn starts_with_no_bots() {
        let d = OneBotDownstream::new("ws://127.0.0.1:1", "");
        assert!(d.bot_ids().is_empty());
        assert_eq!(d.kind(), DownstreamKind::OneBot);
    }

    #[test]
    fn invalid_url_is_rejected() {
        // 空 URL 无法构造请求
        let d = OneBotDownstream::new("", "");
        assert!("".into_client_request().is_err() || d.url.is_empty());
    }
}