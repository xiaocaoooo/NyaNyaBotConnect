//! OneBot v11 的多形态支持：在正向 WS 之外，补齐 HTTP API / HTTP Webhook / 反向 WS。
//!
//! # 四种形态的方向
//!
//! | 形态 | 谁监听 | 用途 |
//! |---|---|---|
//! | 正向 WS | 协议端 | 事件 + 调用（双向，已由 [`super::onebot::OneBotDownstream`] 提供）|
//! | 反向 WS | **Connect** | 事件 + 调用（协议端连进来）|
//! | HTTP API | 协议端 | **仅调用**（我们 POST）|
//! | HTTP Webhook | **Connect** | **仅事件**（协议端推给我们）|
//!
//! # 组合
//!
//! [`OneBotMulti`] 把「出站」与「入站」分开组合：
//! - 出站（`call`）：优先 HTTP API；没有则用反向 WS 的活跃连接
//! - 入站（事件）：反向 WS 与 Webhook 可同时开，事件都汇入同一个 sink
//!
//! # 为什么不在同一个实例里同时监听反向 WS 与 Webhook
//!
//! 二者都能给事件，但端口不同、鉴权方式不同。允许多个入站源同时存在是合理的
//! （例如协议端同时配了反向 WS 和 Webhook 做冗余），重复事件由上游按 `real_seq` 去重。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

use super::{Downstream, DownstreamKind, EventSink};

const CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// OneBot 多形态配置。
#[derive(Debug, Clone, Default)]
pub struct OneBotMultiConfig {
    /// 反向 WS 监听地址（如 `0.0.0.0:6700`）。空表示不开。
    pub reverse_ws_listen: String,
    /// HTTP API 根地址（如 `http://127.0.0.1:5700`）。空表示不用。
    pub http_api_base: String,
    /// HTTP Webhook 监听地址（如 `0.0.0.0:5701`）。空表示不开。
    pub http_webhook_listen: String,
    /// 统一 access_token。
    pub access_token: String,
}

impl OneBotMultiConfig {
    pub fn is_empty(&self) -> bool {
        self.reverse_ws_listen.is_empty()
            && self.http_api_base.is_empty()
            && self.http_webhook_listen.is_empty()
    }
}

/// 反向 WS 的一条活跃连接：用于向协议端回包与发送调用。
struct RevSession {
    tx: mpsc::UnboundedSender<WsMessage>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>,
    /// 连接标识。用于「清理时只清自己」，避免旧连接把新连接清掉。
    conn_id: u64,
}

/// OneBot 多形态下游。
pub struct OneBotMulti {
    cfg: OneBotMultiConfig,
    /// 反向 WS 活跃连接（通常只有一条）。
    session: Arc<Mutex<Option<RevSession>>>,
    /// bot 号。
    self_id: Arc<Mutex<Option<i64>>>,
    /// 已识别提供者：首次成功调用后惰性探测。
    provider: Arc<Mutex<Option<super::provider::ImProvider>>>,
    /// 探测未完成时防止重复探测的标记。
    detecting: tokio::sync::Mutex<()>,
}

impl OneBotMulti {
    pub fn new(cfg: OneBotMultiConfig) -> Self {
        Self {
            cfg,
            session: Arc::new(Mutex::new(None)),
            self_id: Arc::new(Mutex::new(None)),
            provider: Arc::new(Mutex::new(None)),
            detecting: tokio::sync::Mutex::new(()),
        }
    }

    /// 启动所有已配置的入站源。
    pub fn spawn(self: Arc<Self>, sink: EventSink) -> Result<Vec<tokio::task::JoinHandle<()>>> {
        let mut handles = Vec::new();

        if !self.cfg.reverse_ws_listen.is_empty() {
            handles.push(self.clone().spawn_reverse_ws(sink.clone())?);
        }
        if !self.cfg.http_webhook_listen.is_empty() {
            handles.push(self.clone().spawn_webhook(sink)?);
        }
        if handles.is_empty() && self.cfg.http_api_base.is_empty() {
            bail!("onebot: 至少需要一种形态（reverse_ws / http_api / http_webhook）");
        }
        Ok(handles)
    }

    // ---------- 反向 WS 服务端 ----------

    fn spawn_reverse_ws(self: Arc<Self>, sink: EventSink) -> Result<tokio::task::JoinHandle<()>> {
        let addr: std::net::SocketAddr = self
            .cfg
            .reverse_ws_listen
            .parse()
            .context("onebot: 无效的 reverse_ws_listen")?;

        let state = Arc::new(RevState {
            this: self.clone(),
            sink,
        });

        let app = Router::new()
            .route("/", get(reverse_upgrade))
            .route("/onebot/v11/ws", get(reverse_upgrade))
            .with_state(state);

        Ok(tokio::spawn(async move {
            let listener = match tokio::net::TcpListener::bind(addr).await {
                Ok(l) => l,
                Err(err) => {
                    warn!(%addr, error = %err, "onebot reverse_ws: bind failed");
                    return;
                }
            };
            info!(%addr, "onebot reverse_ws: listening");
            if let Err(err) = axum::serve(listener, app).await {
                warn!(error = %err, "onebot reverse_ws: serve ended");
            }
        }))
    }

    // ---------- HTTP Webhook 服务端 ----------

    fn spawn_webhook(self: Arc<Self>, sink: EventSink) -> Result<tokio::task::JoinHandle<()>> {
        let addr: std::net::SocketAddr = self
            .cfg
            .http_webhook_listen
            .parse()
            .context("onebot: 无效的 http_webhook_listen")?;

        let state = Arc::new(HookState {
            this: self.clone(),
            token: self.cfg.access_token.clone(),
            sink,
        });

        let app = Router::new()
            .route("/", post(webhook_receive))
            .with_state(state);

        Ok(tokio::spawn(async move {
            let listener = match tokio::net::TcpListener::bind(addr).await {
                Ok(l) => l,
                Err(err) => {
                    warn!(%addr, error = %err, "onebot webhook: bind failed");
                    return;
                }
            };
            info!(%addr, "onebot webhook: listening");
            if let Err(err) = axum::serve(listener, app).await {
                warn!(error = %err, "onebot webhook: serve ended");
            }
        }))
    }

    /// 记录 self_id（任何入站事件都会带）。
    fn note_self_id(&self, event: &Value) {
        if let Some(id) = event.get("self_id").and_then(Value::as_i64) {
            *self.self_id.lock().expect("self_id mutex") = Some(id);
        }
    }

    /// 经反向 WS 发一次调用。
    async fn call_via_reverse(&self, action: &str, params: Value) -> Result<Value> {
        let (tx, pending) = {
            let guard = self.session.lock().expect("session mutex");
            match guard.as_ref() {
                Some(s) => (s.tx.clone(), s.pending.clone()),
                None => bail!("onebot reverse_ws: 无活跃连接"),
            }
        };

        let echo = crate::shared::next_request_id();
        let (resp_tx, resp_rx) = oneshot::channel();
        pending
            .lock()
            .expect("pending mutex")
            .insert(echo.clone(), resp_tx);

        let req = json!({
            "action": action,
            "params": if params.is_null() { json!({}) } else { params },
            "echo": echo,
        });

        if tx.send(WsMessage::Text(req.to_string().into())).is_err() {
            pending.lock().expect("pending mutex").remove(&echo);
            bail!("onebot reverse_ws: 发送失败");
        }

        match tokio::time::timeout(CALL_TIMEOUT, resp_rx).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(_)) => bail!("onebot reverse_ws: 回复通道取消"),
            Err(_) => {
                pending.lock().expect("pending mutex").remove(&echo);
                bail!("onebot reverse_ws: '{action}' 超时")
            }
        }
    }

    /// 经 HTTP API 发一次调用。
    async fn call_via_http(&self, action: &str, params: Value) -> Result<Value> {
        let base = self.cfg.http_api_base.trim_end_matches('/');
        let hostport = base
            .strip_prefix("http://")
            .context("onebot http_api: 仅支持明文 http://（TLS 交给反代）")?;
        let body = if params.is_null() {
            "{}".to_string()
        } else {
            params.to_string()
        };

        let mut auth = String::new();
        if !self.cfg.access_token.is_empty() {
            auth = format!("Authorization: Bearer {}\r\n", self.cfg.access_token);
        }
        let req = format!(
            "POST /{action} HTTP/1.1\r\nHost: {hostport}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );

        let fut = async {
            let mut stream = tokio::net::TcpStream::connect(hostport)
                .await
                .with_context(|| format!("onebot http_api: 连接 {hostport}"))?;
            stream.write_all(req.as_bytes()).await.context("write")?;
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.context("read")?;
            Ok::<Vec<u8>, anyhow::Error>(buf)
        };

        let raw = tokio::time::timeout(CALL_TIMEOUT, fut)
            .await
            .map_err(|_| anyhow::anyhow!("onebot http_api: '{action}' 超时"))??;

        parse_http_json(&raw)
    }

    /// 惰性探测提供者：只在第一次有效调用时执行一次。
    ///
    /// 探测使用 `get_level_info` 这一所有 OneBot 实现都支持的基础动作，
    /// 所以先探测再发目标请求是安全的（不会因平台不支持而失败）。
    async fn ensure_provider_detected(&self) {
        // 已探测过则直接返回
        if self.provider.lock().expect("provider mutex").is_some() {
            return;
        }
        // 防并发重复探测
        let _guard = self.detecting.lock().await;
        // 双重检查：等锁期间可能已被别人填上
        if self.provider.lock().expect("provider mutex").is_some() {
            return;
        }

        if let Ok(ver) = self
            .call_without_quirks(0, "get_version_info", Value::Null)
            .await
        {
            let detected = super::provider::provider_from_version_info(&ver);
            let quirks = super::provider::ProviderQuirks::of(&detected);
            info!(
                provider = detected.name(),
                "onebot downstream: provider identified"
            );
            if let Some(note) = quirks.stability_note() {
                warn!(note, "onebot downstream: provider stability note");
            }
            *self.provider.lock().expect("provider mutex") = Some(detected);
        }
    }

    /// 内部调用：跳过 quirks 拦截（探测本身要用）。
    async fn call_without_quirks(
        &self,
        _self_id: i64,
        action: &str,
        params: Value,
    ) -> Result<Value> {
        if !self.cfg.http_api_base.is_empty() {
            self.call_via_http(action, params).await
        } else {
            self.call_via_reverse(action, params).await
        }
    }
}

#[async_trait]
impl Downstream for OneBotMulti {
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
        self.provider
            .lock()
            .expect("provider mutex")
            .clone()
            .unwrap_or(super::provider::ImProvider::Unknown("(未探测)".into()))
    }

    async fn call(&self, _self_id: i64, action: &str, params: Value) -> Result<Value> {
        // 惰性识别提供者（一次），随后按差异表本地拦截
        self.ensure_provider_detected().await;

        {
            let guard = self.provider.lock().expect("provider mutex");
            if let Some(name) = guard
                .as_ref()
                .filter(|detected| !super::provider::ProviderQuirks::of(detected).supports(action))
                .map(|detected| detected.name().to_string())
            {
                drop(guard);
                return Ok(json!({
                    "status": "failed",
                    "retcode": 1404,
                    "msg": format!("action '{action}' is not supported by {name}"),
                }));
            }
        }

        // 出站优先 HTTP API（无状态、最稳），否则退回反向 WS
        if !self.cfg.http_api_base.is_empty() {
            self.call_via_http(action, params).await
        } else {
            self.call_via_reverse(action, params).await
        }
    }
}

// ---------- 反向 WS 处理 ----------

struct RevState {
    this: Arc<OneBotMulti>,
    sink: EventSink,
}

async fn reverse_upgrade(ws: WebSocketUpgrade, State(state): State<Arc<RevState>>) -> Response {
    ws.on_upgrade(move |socket| async move {
        if let Err(err) = handle_reverse(socket, state).await {
            warn!(error = %err, "onebot reverse_ws: 连接结束");
        }
    })
    .into_response()
}

async fn handle_reverse(socket: WebSocket, state: Arc<RevState>) -> Result<()> {
    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<WsMessage>();
    let pending: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // 发布为当前活跃连接
    let conn_id = next_conn_id();
    *state.this.session.lock().expect("session mutex") = Some(RevSession {
        tx: tx.clone(),
        pending: pending.clone(),
        conn_id,
    });

    // 写任务
    let write = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(msg).await.is_err() {
                break;
            }
        }
    });

    // 读任务
    while let Some(frame) = receiver.next().await {
        let Ok(frame) = frame else { break };
        let text = match frame {
            WsMessage::Text(t) => t,
            _ => continue,
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let is_event = value.get("post_type").is_some();
        let echo = value.get("echo").and_then(|v| v.as_str());

        if let Some(echo) = echo.filter(|_| !is_event) {
            let waiter = pending.lock().expect("pending mutex").remove(echo);
            if let Some(w) = waiter {
                let _ = w.send(value);
            }
            continue;
        }
        if is_event {
            state.this.note_self_id(&value);
            (state.sink)(value);
        }
    }

    write.abort();
    // 只在「当前登记的仍是本连接」时才清空。
    // 否则协议端快速重连时，旧连接的退出会把新连接一并抹掉，
    // 导致 Connect 之后再也发不出调用。
    {
        let mut guard = state.this.session.lock().expect("session mutex");
        if guard.as_ref().map(|s| s.conn_id) == Some(conn_id) {
            *guard = None;
        }
    }
    Ok(())
}

// ---------- Webhook 处理 ----------

struct HookState {
    this: Arc<OneBotMulti>,
    token: String,
    sink: EventSink,
}

#[derive(Deserialize)]
struct TokenQuery {
    access_token: Option<String>,
}

async fn webhook_receive(
    State(state): State<Arc<HookState>>,
    Query(q): Query<TokenQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !state.token.is_empty()
        && crate::shared::check_inbound_token(&state.token, &headers, q.access_token.as_deref())
            .is_err()
    {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    let Ok(event) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid json").into_response();
    };
    state.this.note_self_id(&event);
    (state.sink)(event);
    StatusCode::NO_CONTENT.into_response()
}

fn parse_http_json(raw: &[u8]) -> Result<Value> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .context("onebot http_api: 响应格式错误")?;
    let head = String::from_utf8_lossy(&raw[..sep]);
    let body = &raw[sep + 4..];
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if status != 200 {
        return Ok(
            json!({"status":"failed","retcode":-(status as i64),"msg":format!("HTTP {status}")}),
        );
    }
    serde_json::from_slice::<Value>(body).context("onebot http_api: 响应非 JSON")
}

fn next_conn_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(1);
    N.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_config_is_empty() {
        assert!(OneBotMultiConfig::default().is_empty());
    }

    #[test]
    fn http_only_is_not_empty() {
        let c = OneBotMultiConfig {
            http_api_base: "http://127.0.0.1:5700".into(),
            ..Default::default()
        };
        assert!(!c.is_empty());
    }

    #[test]
    fn constant_time_compare_works() {
        assert!(crate::shared::constant_time_eq("abc", "abc"));
        assert!(!crate::shared::constant_time_eq("abc", "abd"));
        assert!(!crate::shared::constant_time_eq("abc", "ab"));
    }

    #[test]
    fn parses_200_and_non_200() {
        let ok = parse_http_json(b"HTTP/1.1 200 OK\r\n\r\n{\"retcode\":0}").unwrap();
        assert_eq!(ok["retcode"], 0);
        let bad = parse_http_json(b"HTTP/1.1 500 X\r\n\r\n").unwrap();
        assert_eq!(bad["retcode"], -500);
    }

    #[tokio::test]
    async fn call_without_any_form_fails() {
        let m = OneBotMulti::new(OneBotMultiConfig::default());
        // 无 http_api_base 且无反向连接
        assert!(m.call(0, "get_status", Value::Null).await.is_err());
    }

    #[test]
    fn ids_unique() {
        assert_ne!(
            crate::shared::next_request_id(),
            crate::shared::next_request_id()
        );
    }

    async fn free_port() -> u16 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        l.local_addr().expect("addr").port()
    }

    /// 真实网络：mock 协议端连入 Connect 的反向 WS，双向收发都要通。
    #[tokio::test]
    async fn reverse_ws_round_trip() {
        let port = free_port().await;
        let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let sink: EventSink = Arc::new(move |v: Value| {
            let _ = ev_tx.send(v);
        });

        let multi = Arc::new(OneBotMulti::new(OneBotMultiConfig {
            reverse_ws_listen: format!("127.0.0.1:{port}"),
            ..Default::default()
        }));
        let _handles = multi.clone().spawn(sink).expect("spawn");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;

        // mock 协议端连入
        let url = format!("ws://127.0.0.1:{port}/");
        let (mut ws, _) = tokio_tungstenite::connect_async(&url)
            .await
            .expect("ws connect");

        // 提供者探测是**惰性**的：首次 call() 才触发。这里不单独触发，
        // 由测试末尾的 ② 调用自然完成（其第一帧将是 get_version_info，
        // mock 端按 echo 回包即可，无需特殊处理）。

        // ① 协议端推事件 → Connect sink 收到
        let ev = json!({
            "post_type":"message","message_type":"group","self_id":10001,
            "group_id":42,"user_id":7,
            "raw_message":"[CQ:at,qq=10001] reverse ws","real_seq":31
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            ev.to_string().into(),
        ))
        .await
        .expect("send event");

        let got = tokio::time::timeout(std::time::Duration::from_secs(3), ev_rx.recv())
            .await
            .expect("event timeout")
            .expect("channel closed");
        assert_eq!(got["raw_message"], json!("[CQ:at,qq=10001] reverse ws"));
        assert_eq!(got["real_seq"], json!(31));

        // self_id 被记录
        assert_eq!(multi.bot_ids(), vec![10001]);

        // ② Connect 调用 → 首次调用先触发惰性探测（get_version_info），
        //    随后才是业务请求（get_status）。mock 对两种都按 echo 回标准响应。
        let call = tokio::spawn({
            let m = multi.clone();
            async move { m.call(10001, "get_status", Value::Null).await }
        });

        // 探测是惰性的，所以这里会先收到 get_version_info，再收 get_status。
        // 循环应答直到业务请求出现。
        let mut online = false;
        for _ in 0..3 {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(3), ws.next())
                .await
                .expect("request timeout")
                .expect("stream ended")
                .expect("ws error");
            let text = match frame {
                tokio_tungstenite::tungstenite::Message::Text(t) => t,
                other => panic!("{other:?}"),
            };
            let req: Value = serde_json::from_str(&text).expect("json");
            let echo = req["echo"].clone();
            assert!(echo.is_string(), "echo must be present");
            match req["action"].as_str() {
                Some("get_version_info") => {
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        json!({"status":"ok","retcode":0,
                               "data":{"app_name":"TestImpl","protocol_version":"v11"},
                               "echo":echo})
                        .to_string()
                        .into(),
                    ))
                    .await
                    .expect("probe reply");
                }
                Some("get_status") => {
                    ws.send(tokio_tungstenite::tungstenite::Message::Text(
                        json!({"status":"ok","retcode":0,"data":{"online":true},"echo":echo})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .expect("send reply");
                    online = true;
                    break;
                }
                other => panic!("unexpected action: {other:?}"),
            }
        }
        assert!(online, "应收到 get_status");

        let resp = call.await.expect("task").expect("call failed");
        assert_eq!(resp["status"], json!("ok"));
        assert_eq!(resp["data"]["online"], json!(true));
    }

    /// 真实网络：mock 协议端 POST 事件到 Connect 的 Webhook。
    #[tokio::test]
    async fn webhook_receives_event_and_checks_token() {
        let port = free_port().await;
        let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let sink: EventSink = Arc::new(move |v: Value| {
            let _ = ev_tx.send(v);
        });

        let multi = Arc::new(OneBotMulti::new(OneBotMultiConfig {
            http_webhook_listen: format!("127.0.0.1:{port}"),
            access_token: "s3cret".into(),
            ..Default::default()
        }));
        let _h = multi.clone().spawn(sink).expect("spawn");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;

        // 错误 token → 401，且事件不落地
        let code = post_raw(port, "wrong", &json!({"self_id": 1})).await;
        assert_eq!(code, 401);

        // 正确 token → 204，事件送达
        let ev = json!({
            "post_type":"message","message_type":"group","self_id":10001,
            "group_id":9,"user_id":8,"raw_message":"[CQ:at,qq=10001] hook","real_seq":41
        });
        let code = post_raw(port, "s3cret", &ev).await;
        assert_eq!(code, 204);

        let got = tokio::time::timeout(std::time::Duration::from_secs(3), ev_rx.recv())
            .await
            .expect("event timeout")
            .expect("closed");
        assert_eq!(got["real_seq"], json!(41));
    }

    /// 真实网络：识别提供者 + 按平台差异本地拦截。
    ///
    /// mock 一个自称 PicoOnebot 的协议端（只能收发 WS），连上后：
    /// 1. 第一次调用会触发探测，把 app_name 识别为 PicoOnebot
    /// 2. 调群管理动作 → 被 quirks 本地拦截（retcode 1404，**不发网络请求**）
    /// 3. 调基础动作 → 正常送达协议端
    #[tokio::test]
    async fn provider_detection_and_quirks_enforcement() {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::Message as WsMsg;

        let port = free_port().await;
        let sink: EventSink = Arc::new(|_| {});
        let multi = Arc::new(OneBotMulti::new(OneBotMultiConfig {
            reverse_ws_listen: format!("127.0.0.1:{port}"),
            ..Default::default()
        }));
        let _h = multi.clone().spawn(sink).expect("spawn");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let url = format!("ws://127.0.0.1:{port}/");

        // 协议端直接连入（multi 监听反向 WS），模拟一个自称 PicoOnebot 的实现。
        let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.expect("ws");

        // 探测是**惰性**的：必须先有一个 call() 触发它。
        // 用一个最基础的动作用作触发（探测本身会先发 get_version_info）。
        let _trigger = tokio::spawn({
            let m = multi.clone();
            async move { m.call(0, "get_login_info", Value::Null).await }
        });

        // 收到首个请求必是 get_version_info（探测），回 PicoOnebot 身份
        let req = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("detect timeout")
            .expect("stream")
            .expect("ws");
        let text = match req {
            WsMsg::Text(t) => t,
            other => panic!("unexpected {other:?}"),
        };
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["action"], json!("get_version_info"), "首次调用应触发探测");
        let echo = v["echo"].clone();
        ws.send(WsMsg::Text(json!({
            "status": "ok", "retcode": 0,
            "data": { "app_name": "PicoOnebot", "app_version": "0.1.0", "protocol_version": "v11" },
            "echo": echo
        }).to_string().into())).await.unwrap();

        // 探测结果落地是异步链路（读循环 → pending 唤醒 → 写字段），
        // 回包后不能立即断言，轮询等待最多 2 秒。
        let detected = {
            let mut got = multi.provider();
            for _ in 0..40 {
                if !matches!(got, crate::downstream::provider::ImProvider::Unknown(_)) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                got = multi.provider();
            }
            got
        };
        assert_eq!(
            detected,
            crate::downstream::provider::ImProvider::PicoOnebot,
            "应识别为 PicoOnebot"
        );

        // trigger 的 get_login_info 在探测完成后会被发出，
        // 必须先消费并应答它，否则它会占住流导致后续超时。
        {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
                .await
                .expect("trigger req")
                .expect("stream")
                .expect("ws");
            let t = match frame {
                WsMsg::Text(t) => t,
                o => panic!("{o:?}"),
            };
            let v: Value = serde_json::from_str(&t).unwrap();
            assert_eq!(
                v["action"],
                json!("get_login_info"),
                "探测后应紧跟 trigger 的请求"
            );
            let echo = v["echo"].clone();
            ws.send(WsMsg::Text(
                json!({
                    "status": "ok", "retcode": 0,
                    "data": { "user_id": 10001 }, "echo": echo
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        }

        // group_poke：PicoOnebot 不支持 → 本地拦截（协议端不应收到任何包）
        let resp = multi.call(0, "group_poke", json!({})).await.expect("call");
        assert_eq!(resp["status"], json!("failed"));
        assert_eq!(resp["retcode"], json!(1404));
        assert!(resp["msg"].as_str().unwrap().contains("PicoOnebot"));

        // 关键：被拦截的动作**不应**通过网络发出 —— 下一条收到的应是后续动作
        let call = tokio::spawn({
            let m = multi.clone();
            async move { m.call(0, "get_login_info", Value::Null).await }
        });
        let req = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("req timeout")
            .expect("stream")
            .expect("ws");
        let text = match req {
            WsMsg::Text(t) => t,
            other => panic!("unexpected {other:?}"),
        };
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            v["action"],
            json!("get_login_info"),
            "拦截的动作不应发到协议端；接下来收到的必须是基础动作"
        );
        let echo = v["echo"].clone();
        ws.send(WsMsg::Text(
            json!({
                "status": "ok", "retcode": 0,
                "data": { "user_id": 10001 }, "echo": echo
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let resp = call.await.unwrap().expect("basic call");
        assert_eq!(resp["status"], json!("ok"));

        let _ = ws.close(None).await;
    }

    /// 回归测试：协议端快速重连时，**旧连接的退出不能把新连接清掉**。
    ///
    /// 修复前的缺陷：`handle_reverse` 在连接结束时无条件 `session = None`，
    /// 若此时 session 已被新连接替换，新连接会被一并抹掉，
    /// 之后所有 `call` 都报「无活跃连接」。
    #[tokio::test]
    async fn old_connection_exit_does_not_clobber_new_session() {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message as WsMsg;

        let port = free_port().await;
        let sink: EventSink = Arc::new(|_| {});
        let multi = Arc::new(OneBotMulti::new(OneBotMultiConfig {
            reverse_ws_listen: format!("127.0.0.1:{port}"),
            ..Default::default()
        }));
        let _h = multi.clone().spawn(sink).expect("spawn");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let url = format!("ws://127.0.0.1:{port}/");

        // 连接 A
        let (mut a, _) = tokio_tungstenite::connect_async(&url).await.expect("ws A");

        // 连接 B（替换 A）
        let (mut b, _) = tokio_tungstenite::connect_async(&url).await.expect("ws B");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;

        // 关闭 A：A 的 handle_reverse 会走到清理逻辑
        let _ = a.close(None).await;
        drop(a);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;

        // 关键断言：B 仍然可用。
        // 探测是惰性的：首次 call 触发 get_version_info，之后才是 get_status。
        let call = tokio::spawn({
            let m = multi.clone();
            async move { m.call(10001, "get_status", Value::Null).await }
        });

        let mut answered = false;
        for _ in 0..3 {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(3), {
                use futures_util::StreamExt;
                b.next()
            })
            .await
            .expect("B 应仍能收到请求（修复前这里会超时）")
            .expect("stream ended")
            .expect("ws error");

            let text = match frame {
                WsMsg::Text(t) => t,
                other => panic!("{other:?}"),
            };
            let req: Value = serde_json::from_str(&text).expect("json");
            let echo = req["echo"].clone();
            match req["action"].as_str() {
                Some("get_version_info") => {
                    b.send(WsMsg::Text(
                        json!({"status":"ok","retcode":0,"data":{"app_name":"X"},"echo":echo})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .expect("probe reply");
                }
                _ => {
                    b.send(WsMsg::Text(
                        json!({"status":"ok","retcode":0,"data":{},"echo":echo})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .expect("reply");
                    answered = true;
                    break;
                }
            }
        }
        assert!(answered, "应收到业务请求");
        b.close(None).await.ok();

        let resp = call.await.expect("task").expect("call should succeed");
        assert_eq!(resp["status"], json!("ok"));
    }

    /// 连接号必须单调递增且互不相同。
    #[test]
    fn conn_ids_are_unique() {
        let a = next_conn_id();
        let b = next_conn_id();
        assert_ne!(a, b);
        assert!(b > a);
    }

    /// 无任何形态配置时 spawn 必须报错，而不是静默成功。
    #[tokio::test]
    async fn spawn_with_no_forms_fails() {
        let m = Arc::new(OneBotMulti::new(OneBotMultiConfig::default()));
        let sink: EventSink = Arc::new(|_| {});
        assert!(m.spawn(sink).is_err());
    }

    /// 手搓 HTTP POST，避免为测试引入 reqwest。
    async fn post_raw(port: u16, token: &str, body: &Value) -> u16 {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        let payload = body.to_string();
        let req = format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        );
        stream.write_all(req.as_bytes()).await.expect("write");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.expect("read");
        String::from_utf8_lossy(&buf)
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse().ok())
            .unwrap_or(0)
    }
}
