//! NyaNyaBotConnect 可执行入口。
//!
//! # 用法
//!
//! ```bash
//! nyanyabot-connect keygen              # 生成静态密钥对（首次配对）
//! nyanyabot-connect run <config.json>   # 启动：连上游 + 连下游 + 双向桥接
//! ```
//!
//! # 启动顺序
//!
//! ```text
//! 1. 读配置
//! 2. 建下游（按 kind）并起它的事件循环 → 事件先进 channel
//! 3. 连上游 WS，做 KKpsk0 initiator 握手
//! 4. 起会话循环；把 channel 里的事件转发给上游
//! 5. 发送 control/hello 告知上游自己持有哪些 bot
//! ```
//!
//! 第 2 步与第 3 步的顺序是被 channel 解耦的：下游可能先于上游连接产生事件，
//! 这些事件先堆积在 channel 里，等会话就绪后再补发，不会丢。

use std::sync::Arc;

use anyhow::{Context, Result};
use nyanyabot_connect::config::{Config, b64};
use nyanyabot_connect::downstream::{
    Downstream, MilkyDownstream, OneBotDownstream, OneBotMulti, OneBotMultiConfig, SatoriDownstream,
};
use nyanyabot_connect::{crypto, session, wsstream::WsByteStream};
use serde_json::Value;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();

    match command.as_str() {
        "keygen" => print_keypair(),
        "run" => {
            let path = args
                .next()
                .context("用法：nyanyabot-connect run <config.json>")?;
            run(&path).await
        }
        "" | "help" | "--help" | "-h" => {
            print_help();
            Ok(())
        }
        other => {
            eprintln!("未知命令：{other}");
            print_help();
            std::process::exit(2);
        }
    }
}

/// 按配置建立下游。
fn build_downstream(
    ds: &nyanyabot_connect::config::DownstreamConfig,
) -> Result<Arc<dyn Downstream>> {
    match ds.kind.as_str() {
        "onebot" => {
            if ds.url.trim().is_empty() {
                anyhow::bail!("downstream.kind=onebot 需要配置 url");
            }
            Ok(Arc::new(OneBotDownstream::new(&ds.url, &ds.access_token)))
        }
        "milky" => {
            if ds.endpoint.trim().is_empty() {
                anyhow::bail!("downstream.kind=milky 需要配置 endpoint");
            }
            Ok(Arc::new(MilkyDownstream::new(
                &ds.endpoint,
                &ds.access_token,
            )))
        }
        "satori" => {
            if ds.endpoint.trim().is_empty() {
                anyhow::bail!("downstream.kind=satori 需要配置 endpoint");
            }
            if ds.platform.trim().is_empty() {
                anyhow::bail!("downstream.kind=satori 需要配置 platform");
            }
            Ok(Arc::new(SatoriDownstream::new(
                &ds.endpoint,
                &ds.platform,
                ds.user_id,
                &ds.access_token,
            )))
        }
        other => anyhow::bail!("未知 downstream.kind：{other}（支持 onebot / milky / satori）"),
    }
}

/// 启动桥接。
async fn run(config_path: &str) -> Result<()> {
    let cfg = Config::load(config_path)?;
    info!(
        upstream = %cfg.upstream.url,
        downstream = %cfg.downstream.kind,
        "nyanyabot-connect starting"
    );

    // ---- 1. 下游：事件先进 channel，等会话就绪后再补发 ----
    let downstream = build_downstream(&cfg.downstream)?;
    let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let sink: nyanyabot_connect::downstream::EventSink = Arc::new(move |v: Value| {
        let _ = ev_tx.send(v);
    });

    // 各下游的 spawn 形态不同
    match cfg.downstream.kind.as_str() {
        "onebot" => {
            // OneBot 有多种形态：若配置了 reverse_ws / http_api / http_webhook 任一项，
            // 走多形态实现；否则走传统的正向 WS。
            let d = &cfg.downstream;
            let multi = !d.reverse_ws_listen.is_empty()
                || !d.http_api_base.is_empty()
                || !d.http_webhook_listen.is_empty();

            if multi {
                let ds = Arc::new(OneBotMulti::new(OneBotMultiConfig {
                    reverse_ws_listen: d.reverse_ws_listen.clone(),
                    http_api_base: d.http_api_base.clone(),
                    http_webhook_listen: d.http_webhook_listen.clone(),
                    access_token: d.access_token.clone(),
                }));
                ds.clone()
                    .spawn(sink.clone())
                    .context("启动 onebot 多形态入站")?;
            } else {
                let ds = Arc::new(OneBotDownstream::new(&d.url, &d.access_token));
                ds.spawn(sink.clone());
            }
        }
        "milky" => {
            let ds = Arc::new(MilkyDownstream::new(
                &cfg.downstream.endpoint,
                &cfg.downstream.access_token,
            ));
            ds.spawn(sink.clone()).context("启动 milky 事件循环")?;
        }
        "satori" => {
            let ds = Arc::new(SatoriDownstream::new(
                &cfg.downstream.endpoint,
                &cfg.downstream.platform,
                cfg.downstream.user_id,
                &cfg.downstream.access_token,
            ));
            ds.spawn(sink.clone()).context("启动 satori 事件循环")?;
        }
        _ => unreachable!("已在 build_downstream 校验"),
    }

    // ---- 2. 上游：WS 连接 + initiator 握手 ----
    let key_id = cfg.key_id_bytes()?;
    let local_private = b64(&cfg.upstream.private_key, "upstream.private_key")?;
    let remote_public = b64(
        &cfg.upstream.remote_public_key,
        "upstream.remote_public_key",
    )?;
    let psk = b64(&cfg.upstream.psk, "upstream.psk")?;

    let (socket, _resp) = tokio_tungstenite::connect_async(&cfg.upstream.url)
        .await
        .with_context(|| format!("连接上游 {} 失败", cfg.upstream.url))?;
    let mut stream = WsByteStream::new(socket);

    let transport = session::handshake(&mut stream, &key_id, &local_private, &remote_public, &psk)
        .await
        .context("上游握手失败")?;
    info!("上游握手完成");

    // ---- 3. 会话循环 ----
    let sess = session::spawn_session(transport, stream, downstream.clone());

    // ---- 4. 上报 bot 列表 ----
    if let Err(err) = sess.hello(&*downstream) {
        warn!(error = %err, "发送 control/hello 失败");
    }

    // ---- 4.5 bot 列表巡检 ----
    // 下游的 bot identified 是异步完成的（连接后 get_login_info 往返），
    // 握手瞬间的 hello 可能赶在识别完成之前发出（生产缺陷：后识别的
    // bot 永远不上报宿主，导致宿主把该 bot 的出站 call 全部拒发）。
    // 周期快照比对，变化即重发 control/hello；对 milky/satori 同样生效。
    {
        let ds = downstream.clone();
        let sess_w = sess.clone();
        tokio::spawn(async move {
            let mut last: Vec<i64> = Vec::new();
            loop {
                let cur = ds.bot_ids();
                if cur != last {
                    if let Err(err) = sess_w.hello(&*ds) {
                        warn!(error = %err, "重发 control/hello 失败");
                    }
                    last = cur;
                }
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        });
    }

    // ---- 5. WebUI（可选）----
    let stats = nyanyabot_connect::webui::Stats::new();
    stats
        .upstream_connected
        .store(true, std::sync::atomic::Ordering::Relaxed);
    if !cfg.webui.listen_addr.is_empty() {
        let bot_ds = downstream.clone();
        let summary = serde_json::json!({
            "upstream_url": cfg.upstream.url,
            "downstream_kind": cfg.downstream.kind,
            "downstream_url": cfg.downstream.url,
            "downstream_endpoint": cfg.downstream.endpoint,
            // 刻意不含 private_key / psk / access_token
        });
        let state = Arc::new(nyanyabot_connect::webui::WebState {
            stats: stats.clone(),
            summary,
            downstream_kind: cfg.downstream.kind.clone(),
            upstream_url: cfg.upstream.url.clone(),
            bot_ids: Box::new(move || bot_ds.bot_ids()),
        });
        match nyanyabot_connect::webui::spawn(&cfg.webui.listen_addr, state) {
            Ok(h) => {
                info!(addr = %cfg.webui.listen_addr, "webui 已启动");
                drop(h);
            }
            Err(err) => warn!(error = %err, "webui 启动失败"),
        }
    }

    // ---- 6. 事件转发：channel → 上游 ----
    info!("桥接就绪");
    while let Some(event) = ev_rx.recv().await {
        let self_id = event
            .get("self_id")
            .and_then(Value::as_i64)
            .or_else(|| downstream.bot_ids().first().copied())
            .unwrap_or(0);
        if let Err(err) = sess.emit_event(self_id, event) {
            warn!(error = %err, "上游已断开");
            break;
        }
        stats
            .events_forwarded
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    warn!("事件通道结束，进程退出");
    Ok(())
}

fn print_keypair() -> Result<()> {
    let (private, public) = crypto::generate_keypair().context("生成密钥对失败")?;
    use base64::Engine as _;
    let enc = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);

    println!("# NyaNyaBotConnect 静态密钥对（Curve25519）");
    println!("# private_key 写入本机配置；public_key 交给 NyaNyaBot 侧登记。");
    println!("private_key = \"{}\"", enc(&private));
    println!("public_key  = \"{}\"", enc(&public));
    println!();
    println!("# 两侧配置需填入同一个 key_id 与 psk。");
    Ok(())
}

fn print_help() {
    println!("NyaNyaBotConnect —— NyaNyaBot 的客户端侧协议桥");
    println!();
    println!("用法：");
    println!("  nyanyabot-connect keygen              生成静态密钥对（首次配对）");
    println!("  nyanyabot-connect run <config.json>   启动桥接");
    println!("  nyanyabot-connect help                显示本帮助");
    println!();
    println!("配置示例：");
    println!("{{");
    println!("  \"upstream\": {{");
    println!("    \"url\": \"ws://127.0.0.1:9443/connect\",");
    println!("    \"key_id\": \"0011223344556677\",");
    println!("    \"private_key\": \"<base64>\",");
    println!("    \"remote_public_key\": \"<base64>\",");
    println!("    \"psk\": \"<base64>\"");
    println!("  }},");
    println!("  \"downstream\": {{ \"kind\": \"onebot\", \"url\": \"ws://127.0.0.1:3001\" }}");
    println!("}}");
}
