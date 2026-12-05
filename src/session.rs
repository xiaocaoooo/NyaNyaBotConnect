//! 上游会话：作为 Noise **initiator** 连 NyaNyaBot，并驱动双向流量。
//!
//! # 拓扑
//!
//! ```text
//! Connect 发起连接 ──→ NyaNyaBot（监听 WSS，扮演 responder）
//! ```
//!
//! Connect 通常在 NAT 后，只能出连，所以它做 initiator。
//!
//! # 握手前导
//!
//! 先发 8 字节明文 `key_id`，双方据此查出 `(对端静态公钥, PSK)`。
//! 随后 `KKpsk0`：initiator 写 m1 → responder 回 m2 → 双方转 transport。
//!
//! # 收发模型
//!
//! ```text
//! 上游 Call   → downstream.call() → Message::Reply → 上游
//! 下游事件    → Message::Event    → 上游
//! ```
//!
//! `Transport` 用 `Mutex` 包裹：Noise 的收发是两个独立 nonce 计数器，
//! 但 Rust 把整个 `TransportState` 视作一个可变对象。每次加解密期间才持锁，
//! 因此**每个方向内的帧序严格一致**（这正是 Noise 的要求）。

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::bridge;
use crate::crypto::{Handshake, Transport};
use crate::downstream::Downstream;
use crate::protocol::Message;

/// key_id 前导长度。
pub const KEY_ID_LEN: usize = 8;

/// 帧长度前缀（u32 BE）。
const LEN_PREFIX: usize = 4;

/// Noise 单消息上限。
const MAX_CIPHERTEXT: usize = 65535;

/// 在给定流上以 initiator 身份完成握手，返回 transport。
///
/// `stream` 是任意双向字节流：生产环境是 WebSocket 的 binary 流，
/// 测试里是 `tokio::io::duplex`。
pub async fn handshake<S>(
    stream: &mut S,
    key_id: &[u8; KEY_ID_LEN],
    local_private: &[u8],
    remote_public: &[u8],
    psk: &[u8],
) -> Result<Transport>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    // 1. 明文 key_id 前导
    stream
        .write_all(key_id)
        .await
        .context("connect: write key_id")?;
    stream.flush().await.context("connect: flush key_id")?;

    let mut handshake = Handshake::initiator(local_private, remote_public, psk)?;

    // 2. m1
    let m1 = handshake.write().context("connect: write m1")?;
    stream
        .write_all(&(m1.len() as u32).to_be_bytes())
        .await
        .context("connect: write m1 len")?;
    stream.write_all(&m1).await.context("connect: write m1")?;
    stream.flush().await.context("connect: flush m1")?;

    // 3. m2
    let mut len_buf = [0u8; LEN_PREFIX];
    stream
        .read_exact(&mut len_buf)
        .await
        .context("connect: read m2 len")?;
    let m2_len = u32::from_be_bytes(len_buf) as usize;
    if m2_len > MAX_CIPHERTEXT {
        bail!("connect: handshake message too large");
    }
    let mut m2 = vec![0u8; m2_len];
    stream
        .read_exact(&mut m2)
        .await
        .context("connect: read m2")?;
    handshake.read(&m2).context("connect: read m2")?;

    handshake
        .into_transport()
        .context("connect: into transport")
}

/// 会话句柄：向下游转发上游请求，向上游推送下游事件。
#[derive(Clone)]
pub struct Session {
    tx: mpsc::UnboundedSender<Message>,
}

impl Session {
    /// 向上游发一条消息（主要给事件与 control 用）。
    pub fn send(&self, msg: Message) -> Result<()> {
        self.tx
            .send(msg)
            .map_err(|_| anyhow::anyhow!("connect: upstream closed"))
    }

    /// 上报下游事件。
    pub fn emit_event(&self, self_id: i64, event: serde_json::Value) -> Result<()> {
        self.send(bridge::event_to_upstream(self_id, event))
    }

    /// 发送 `control/hello`，告知上游自己持有哪些 bot。
    pub fn hello(&self, downstream: &dyn Downstream) -> Result<()> {
        self.send(bridge::hello_from_downstream(downstream))
    }
}

/// 在已握手的流上跑会话循环。
///
/// 返回的 [`Session`] 可用于推送下游事件；读循环在后台任务中运行。
pub fn spawn_session<S>(transport: Transport, stream: S, downstream: Arc<dyn Downstream>) -> Session
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let (tx, rx) = mpsc::unbounded_channel::<Message>();
    let transport = Arc::new(Mutex::new(transport));
    let (mut reader, mut writer) = tokio::io::split(stream);

    // 写任务
    {
        let transport = transport.clone();
        tokio::spawn(async move {
            let mut rx = rx;
            'outer: while let Some(msg) = rx.recv().await {
                // 超过 Noise 单帧上限的消息必须先分片，否则 seal 必然失败
                let fragments = match crate::fragment::fragment(&msg) {
                    Ok(v) => v,
                    Err(err) => {
                        warn!(error = %err, "connect: fragment failed");
                        continue;
                    }
                };

                for piece in fragments {
                    let Ok(plaintext) = piece.encode() else {
                        continue;
                    };
                    let frame = {
                        let mut guard = transport.lock().expect("transport mutex");
                        match guard.seal(&plaintext) {
                            Ok(cipher) => cipher,
                            Err(err) => {
                                // 分片后仍失败说明协议实现有问题；中断以避免后续帧错序
                                warn!(error = %err, "connect: seal failed; closing write loop");
                                break 'outer;
                            }
                        }
                    };
                    let mut out = Vec::with_capacity(LEN_PREFIX + frame.len());
                    out.extend_from_slice(&(frame.len() as u32).to_be_bytes());
                    out.extend_from_slice(&frame);
                    if writer.write_all(&out).await.is_err() {
                        break 'outer;
                    }
                    let _ = writer.flush().await;
                }
            }
            debug!("connect: write loop ended");
        });
    }

    // 读任务
    {
        let transport = transport.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut buf: Vec<u8> = Vec::new();
            let mut reassembler = crate::fragment::Reassembler::new();
            loop {
                let mut chunk = [0u8; 8192];
                let Ok(n) = reader.read(&mut chunk).await else {
                    break;
                };
                if n == 0 {
                    debug!("connect: upstream closed");
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);

                loop {
                    if buf.len() < LEN_PREFIX {
                        break;
                    }
                    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
                    if len == 0 || len > MAX_CIPHERTEXT {
                        warn!(len, "connect: bad frame length; dropping link");
                        return;
                    }
                    if buf.len() < LEN_PREFIX + len {
                        break;
                    }
                    let cipher = buf[LEN_PREFIX..LEN_PREFIX + len].to_vec();
                    buf.drain(..LEN_PREFIX + len);

                    let plaintext = {
                        let mut guard = transport.lock().expect("transport mutex");
                        match guard.open(&cipher) {
                            Ok(p) => p,
                            Err(err) => {
                                warn!(error = %err, "connect: open failed");
                                return;
                            }
                        }
                    };
                    let Ok(msg) = Message::decode(&plaintext) else {
                        continue;
                    };

                    // 分片先进重组器；未收齐则跳过本轮
                    let msg = if let Message::Frag {
                        msg_id,
                        seq,
                        total,
                        data,
                        ..
                    } = msg
                    {
                        match reassembler.push(&msg_id, seq, total, &data) {
                            Ok(Some(whole)) => whole,
                            Ok(None) => continue,
                            Err(err) => {
                                warn!(error = %err, "connect: bad fragment; dropped");
                                continue;
                            }
                        }
                    } else {
                        msg
                    };

                    // 心跳先处理：宿主发 ping 必须回 pong，否则对端按超时判定掉线。
                    // 必须放在 Call 分支之前 —— 后者会部分移动 msg。
                    if let Message::Control { op, .. } = &msg {
                        if *op == crate::protocol::ControlOp::Ping {
                            let _ = tx.send(Message::Control {
                                v: crate::protocol::PROTOCOL_VERSION,
                                id: None,
                                op: crate::protocol::ControlOp::Pong,
                                bots: None,
                                reason: None,
                            });
                        }
                        continue;
                    }

                    if let Message::Call {
                        id,
                        self_id,
                        action,
                        params,
                        ..
                    } = msg
                    {
                        let ds = downstream.clone();
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            let reply =
                                bridge::handle_upstream_call(&*ds, id, self_id, &action, params)
                                    .await;
                            let _ = tx.send(reply);
                        });
                    }

                    // 其余类型（Reply/Event/Frag）在 Connect 侧不应出现或无处理
                }
            }
        });
    }

    Session { tx }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_id_len_matches_protocol() {
        assert_eq!(KEY_ID_LEN, 8);
    }

    #[test]
    fn frame_constants_match_protocol() {
        assert_eq!(LEN_PREFIX, 4);
        assert_eq!(MAX_CIPHERTEXT, 65535);
    }
}
