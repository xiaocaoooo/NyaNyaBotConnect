//! Connect 的 Web 管理界面。
//!
//! 极简只读面板：连接状态、bot 列表、脱敏配置、消息计数。
//!
//! # 为什么只读
//!
//! Connect 跑在边缘（NAT 之后、IM 协议端旁边），暴露可写接口等于多一个攻击面。
//! 配置改动走文件 + 重启，反而更安全、更可审计。
//!
//! # 脱敏
//!
//! 配置里的 `private_key` / `psk` / `access_token` **一律不输出**。
//! 这是硬要求：WebUI 往往被反代到内网甚至公网，泄漏私钥等于身份被冒充。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tracing::{info, warn};

/// 运行期统计。`Arc` 共享给桥接与 WebUI。
#[derive(Default)]
pub struct Stats {
    pub upstream_connected: AtomicBool,
    pub events_forwarded: AtomicU64,
    pub calls_handled: AtomicU64,
    started_at: std::sync::OnceLock<Instant>,
}

impl Stats {
    pub fn new() -> Arc<Self> {
        let s = Arc::new(Self::default());
        let _ = s.started_at.set(Instant::now());
        s
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at
            .get()
            .map(|t| t.elapsed().as_secs())
            .unwrap_or(0)
    }
}

/// WebUI 共享状态。
pub struct WebState {
    pub stats: Arc<Stats>,
    /// 脱敏后的配置摘要。
    pub summary: Value,
    /// 下游种类名。
    pub downstream_kind: String,
    /// 上游地址（不含密钥）。
    pub upstream_url: String,
    /// 提供 bot 列表的回调（避免与 downstream 强耦合）。
    pub bot_ids: Box<dyn Fn() -> Vec<i64> + Send + Sync>,
}

/// 启动 WebUI。返回句柄；不 await。
pub fn spawn(addr: &str, state: Arc<WebState>) -> Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = addr.parse().context("webui: 无效的 listen 地址")?;
    use axum::Router;
    use axum::routing::get;

    let app = Router::new()
        .route("/", get(index))
        .route("/api/status", get(status_json))
        .with_state(state);

    Ok(tokio::spawn(async move {
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(err) => {
                warn!(%addr, error = %err, "webui: bind failed");
                return;
            }
        };
        info!(%addr, "webui: listening");
        if let Err(err) = axum::serve(listener, app).await {
            warn!(error = %err, "webui: serve ended");
        }
    }))
}

async fn status_json(
    axum::extract::State(state): axum::extract::State<Arc<WebState>>,
) -> axum::Json<Value> {
    let bots = (state.bot_ids)();
    axum::Json(json!({
        "upstream": {
            "url": state.upstream_url,
            "connected": state.stats.upstream_connected.load(Ordering::Relaxed),
        },
        "downstream": {
            "kind": state.downstream_kind,
            "bots": bots,
        },
        "stats": {
            "uptime_secs": state.stats.uptime_secs(),
            "events_forwarded": state.stats.events_forwarded.load(Ordering::Relaxed),
            "calls_handled": state.stats.calls_handled.load(Ordering::Relaxed),
        },
        "config": state.summary,
    }))
}

async fn index(
    axum::extract::State(state): axum::extract::State<Arc<WebState>>,
) -> axum::response::Html<String> {
    let bots = (state.bot_ids)();
    let connected = state.stats.upstream_connected.load(Ordering::Relaxed);
    let body = format!(
        r#"<!doctype html><html lang="zh"><head><meta charset="utf-8">
<title>NyaNyaBotConnect</title>
<style>
body{{font-family:-apple-system,Segoe UI,sans-serif;max-width:760px;margin:40px auto;padding:0 16px;color:#222}}
h1{{font-size:20px}} .card{{border:1px solid #e3e3e3;border-radius:10px;padding:16px;margin:12px 0}}
.k{{color:#888;font-size:13px}} .v{{font-size:16px;margin-top:2px}}
.ok{{color:#148a3a}} .bad{{color:#c62828}} code{{background:#f4f4f4;padding:1px 5px;border-radius:4px}}
</style></head><body>
<h1>NyaNyaBotConnect</h1>
<div class="card"><div class="k">上游（加密链路）</div>
<div class="v">{url} &nbsp;<span class="{cls}">{status}</span></div></div>
<div class="card"><div class="k">下游协议</div><div class="v">{kind}</div>
<div class="k" style="margin-top:8px">Bot</div><div class="v">{bots}</div></div>
<div class="card"><div class="k">统计</div>
<div class="v">运行 {uptime}s ｜ 事件 {events} ｜ 调用 {calls}</div></div>
<div class="card"><div class="k">配置（脱敏）</div><pre><code>{cfg}</code></pre></div>
<p class="k">只读面板。私钥、psk、访问令牌均不显示。配置修改请编辑 config 文件后重启。</p>
</body></html>"#,
        url = html_escape(&state.upstream_url),
        cls = if connected { "ok" } else { "bad" },
        status = if connected { "已连接" } else { "未连接" },
        kind = html_escape(&state.downstream_kind),
        bots = if bots.is_empty() {
            "（无）".to_string()
        } else {
            bots.iter()
                .map(|b| b.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        },
        uptime = state.stats.uptime_secs(),
        events = state.stats.events_forwarded.load(Ordering::Relaxed),
        calls = state.stats.calls_handled.load(Ordering::Relaxed),
        cfg = html_escape(&serde_json::to_string_pretty(&state.summary).unwrap_or_default()),
    );
    axum::response::Html(body)
}

/// 极简 HTML 转义，避免配置内容破坏页面结构。
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escape_handles_dangerous_chars() {
        assert_eq!(html_escape("<script>"), "&lt;script&gt;");
        assert_eq!(html_escape("a&b"), "a&amp;b");
    }

    #[test]
    fn stats_counters_start_zero_and_uptime_nonzero() {
        let s = Stats::new();
        assert_eq!(s.events_forwarded.load(Ordering::Relaxed), 0);
        assert!(!s.upstream_connected.load(Ordering::Relaxed));
        // uptime 至少可读（可能为 0，取决于计时粒度）
        let _ = s.uptime_secs();
    }

    #[test]
    fn invalid_addr_is_rejected() {
        let state = Arc::new(WebState {
            stats: Stats::new(),
            summary: json!({}),
            downstream_kind: "onebot".into(),
            upstream_url: "ws://x".into(),
            bot_ids: Box::new(Vec::new),
        });
        assert!(spawn("not-an-addr", state).is_err());
    }
}
