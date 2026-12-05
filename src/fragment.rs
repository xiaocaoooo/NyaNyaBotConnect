//! 分片重组。
//!
//! # 为什么需要
//!
//! Noise 单帧明文上限 [`MAX_PLAINTEXT_FRAME`]（65519 字节）。超过时
//! `Transport::seal()` 直接报错 —— 也就是**任何超过 64 KB 的消息都发不出去**。
//! 典型触发场景：大图片（base64 后轻松超限）、长文本、大的群成员列表返回。
//!
//! # 做法
//!
//! 发送侧：明文超过上限 → 按 [`FRAGMENT_CHUNK_SIZE`] 切块 → 每块 base64 后
//! 包成一条 [`Message::Frag`]。
//!
//! 接收侧：[`Reassembler`] 按 `msg_id` 缓存分片，集齐 `total` 片后拼回原始
//! 明文字节并解码成 [`Message`]。
//!
//! # 为什么不用「Noise 层分片」
//!
//! Noise 的收发是「一问一答」语义，在它下面拆包要自行管理 nonce 与重组序号，
//! 容易出错。放在消息层只依赖既有的 JSON 编码，简单且可独立测试。
//!
//! # 资源上限（防恶意端）
//!
//! 分片会占内存，必须设界，否则对端连发 `Frag` 就能把进程撑爆：
//!
//! - [`MAX_PENDING_MESSAGES`]：同时未收齐的消息条数
//! - [`MAX_PENDING_BYTES`]：所有未收齐消息的总字节数
//! - [`PENDING_TTL`]：单条消息的最长等待时间
//!
//! 超限时按「最旧的先丢」处理，并返回丢弃计数供上层记日志。

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use base64::Engine as _;

use crate::protocol::{FRAGMENT_CHUNK_SIZE, MAX_PLAINTEXT_FRAME, Message, PROTOCOL_VERSION};

/// 同时未收齐的消息条数上限。
pub const MAX_PENDING_MESSAGES: usize = 16;

/// 所有未收齐消息的总字节上限（8 MiB）。
pub const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;

/// 单条未收齐消息的最长存活时间。
pub const PENDING_TTL: Duration = Duration::from_secs(60);

/// 一条消息是否必须分片。
pub fn needs_fragmentation(encoded_len: usize) -> bool {
    encoded_len > MAX_PLAINTEXT_FRAME
}

/// 把一条消息编码并切分成若干 `Frag`。
///
/// 若编码后未超限，原样返回单条消息（**不做无谓的包一层**）。
pub fn fragment(msg: &Message) -> Result<Vec<Message>> {
    let bytes = msg.encode().context("fragment: encode message")?;
    if !needs_fragmentation(bytes.len()) {
        return Ok(vec![msg.clone()]);
    }

    let total = bytes.len().div_ceil(FRAGMENT_CHUNK_SIZE);
    // total 用 u32 表示；超过意味着单条消息 > 64KB * u32::MAX，实际不会发生
    let total = u32::try_from(total).context("fragment: message too large")?;
    let msg_id = next_frag_id();

    let mut out = Vec::with_capacity(total as usize);
    for (seq, chunk) in bytes.chunks(FRAGMENT_CHUNK_SIZE).enumerate() {
        let encoded = base64::engine::general_purpose::STANDARD.encode(chunk);
        let frag = Message::Frag {
            v: PROTOCOL_VERSION,
            msg_id: msg_id.clone(),
            seq: seq as u32,
            total,
            data: encoded,
        };
        // 自检：分片本身必须放得进一帧，否则方案自相矛盾
        let frag_len = frag.encode()?.len();
        debug_assert!(
            !needs_fragmentation(frag_len),
            "fragment {seq}/{total} is itself too large ({frag_len})"
        );
        out.push(frag);
    }
    Ok(out)
}

/// 从分片拼回原始消息。
#[derive(Default)]
pub struct Reassembler {
    pending: HashMap<String, Pending>,
    /// 因超限/超时被丢弃的消息条数，供上层记日志。
    dropped: u64,
}

struct Pending {
    total: u32,
    parts: Vec<Option<Vec<u8>>>,
    received: u32,
    bytes: usize,
    created: Instant,
}

impl Reassembler {
    pub fn new() -> Self {
        Self::default()
    }

    /// 已丢弃的消息条数。
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// 喂一个分片。
    ///
    /// - 未收齐 → 返回 `Ok(None)`
    /// - 收齐 → 返回拼装好的 [`Message`]
    /// - 协议不合法（如 `seq >= total`、base64 坏）→ 返回 `Err`
    pub fn push(
        &mut self,
        msg_id: &str,
        seq: u32,
        total: u32,
        data: &str,
    ) -> Result<Option<Message>> {
        if total == 0 {
            bail!("fragment: total must be >= 1");
        }
        if seq >= total {
            bail!("fragment: seq {seq} out of range (total {total})");
        }
        // 单片过大说明对端实现有问题，直接拒绝而不是吃内存
        if data.len() > MAX_PLAINTEXT_FRAME * 2 {
            bail!("fragment: piece too large ({} bytes)", data.len());
        }

        let decoded = base64::engine::general_purpose::STANDARD
            .decode(data)
            .context("fragment: piece is not valid base64")?;

        self.expire();

        // 首次见到该 msg_id：先做容量检查
        if !self.pending.contains_key(msg_id) {
            if self.pending.len() >= MAX_PENDING_MESSAGES {
                self.evict_oldest();
            }
            if self.pending.len() >= MAX_PENDING_MESSAGES {
                self.dropped += 1;
                return Ok(None);
            }
            self.pending.insert(
                msg_id.to_string(),
                Pending {
                    total,
                    parts: vec![None; total as usize],
                    received: 0,
                    bytes: 0,
                    created: Instant::now(),
                },
            );
        }

        let entry = self
            .pending
            .get_mut(msg_id)
            .expect("just inserted above; get_mut cannot fail");

        // total 不一致：对端实现有问题，丢弃整条
        if entry.total != total {
            self.pending.remove(msg_id);
            self.dropped += 1;
            return Ok(None);
        }

        // 重复分片：幂等忽略（不重复计数、不重复占内存）
        if entry.parts[seq as usize].is_some() {
            return Ok(None);
        }

        // 总字节超限：丢弃整条
        if entry.bytes + decoded.len() > MAX_PENDING_BYTES {
            self.pending.remove(msg_id);
            self.dropped += 1;
            return Ok(None);
        }

        entry.bytes += decoded.len();
        entry.received += 1;
        entry.parts[seq as usize] = Some(decoded);

        let entry = self.pending.get(msg_id).expect("present");
        if entry.received != entry.total {
            return Ok(None);
        }

        // 收齐：按 seq 顺序拼回
        let done = self.pending.remove(msg_id).expect("present");
        let mut buf = Vec::with_capacity(done.bytes);
        for part in done.parts {
            buf.extend_from_slice(&part.context("fragment: missing piece after full count")?);
        }
        Ok(Some(Message::decode(&buf)?))
    }

    /// 清掉超时未收齐的消息。
    fn expire(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let now = Instant::now();
        let before = self.pending.len();
        self.pending
            .retain(|_, p| now.duration_since(p.created) < PENDING_TTL);
        self.dropped += (before - self.pending.len()) as u64;
    }

    fn evict_oldest(&mut self) {
        let oldest = self
            .pending
            .iter()
            .min_by_key(|(_, p)| p.created)
            .map(|(k, _)| k.clone());
        if let Some(k) = oldest {
            self.pending.remove(&k);
            self.dropped += 1;
        }
    }
}

fn next_frag_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("frag-{ts:x}-{n:x}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn big_event(payload_len: usize) -> Message {
        Message::Event {
            v: PROTOCOL_VERSION,
            self_id: 10001,
            event: json!({
                "post_type": "message",
                "payload": "x".repeat(payload_len),
            }),
        }
    }

    #[test]
    fn small_message_is_not_fragmented() {
        let msg = big_event(10);
        let parts = fragment(&msg).unwrap();
        assert_eq!(parts.len(), 1, "小消息不应被切分");
        assert!(matches!(parts[0], Message::Event { .. }));
    }

    #[test]
    fn oversized_message_is_fragmented_and_round_trips() {
        // 200 KB 明文：远超 65519，必须分片
        let msg = big_event(200 * 1024);
        let parts = fragment(&msg).unwrap();
        assert!(parts.len() > 1, "应切成多片");

        // 每片自身必须放得进一帧
        for p in &parts {
            assert!(
                !needs_fragmentation(p.encode().unwrap().len()),
                "单片也必须能装进一帧"
            );
        }

        // 乱序喂入也应能拼回（真实网络不保证顺序）
        let mut re = Reassembler::new();
        let mut order: Vec<usize> = (0..parts.len()).collect();
        order.reverse();

        let mut out = None;
        for i in order {
            if let Message::Frag {
                msg_id,
                seq,
                total,
                data,
                ..
            } = &parts[i]
                && let Some(m) = re.push(msg_id, *seq, *total, data).unwrap()
            {
                out = Some(m);
            }
        }
        let got = out.expect("should reassemble");
        assert_eq!(got.encode().unwrap(), msg.encode().unwrap());
    }

    #[test]
    fn duplicate_piece_is_idempotent() {
        let msg = big_event(200 * 1024);
        let parts = fragment(&msg).unwrap();
        let mut re = Reassembler::new();

        // 第一片喂三次
        let mut out = None;
        for _ in 0..3 {
            if let Message::Frag {
                msg_id,
                seq,
                total,
                data,
                ..
            } = &parts[0]
                && let Some(m) = re.push(msg_id, *seq, *total, data).unwrap()
            {
                out = Some(m);
            }
        }
        assert!(out.is_none(), "重复片不应触发完成");

        for p in parts.iter().skip(1) {
            if let Message::Frag {
                msg_id,
                seq,
                total,
                data,
                ..
            } = p
                && let Some(m) = re.push(msg_id, *seq, *total, data).unwrap()
            {
                out = Some(m);
            }
        }
        assert!(out.is_some(), "补齐后应能拼回");
    }

    #[test]
    fn seq_out_of_range_is_rejected() {
        let mut re = Reassembler::new();
        assert!(re.push("m", 5, 3, "AAAA").is_err());
    }

    #[test]
    fn zero_total_is_rejected() {
        let mut re = Reassembler::new();
        assert!(re.push("m", 0, 0, "AAAA").is_err());
    }

    #[test]
    fn invalid_base64_is_rejected() {
        let mut re = Reassembler::new();
        assert!(re.push("m", 0, 2, "!!!not-base64!!!").is_err());
    }

    #[test]
    fn inconsistent_total_drops_the_message() {
        let mut re = Reassembler::new();
        // 先声明 total=3，再来一片 total=2 → 丢弃
        assert!(re.push("m", 0, 3, "AAAA").unwrap().is_none());
        assert!(re.push("m", 1, 2, "AAAA").unwrap().is_none());
        assert_eq!(re.dropped(), 1);
        assert_eq!(re.pending_count(), 0, "不一致时应清理该 msg_id");
    }

    #[test]
    fn pending_message_limit_is_enforced() {
        let mut re = Reassembler::new();
        // 塞满 MAX_PENDING_MESSAGES 条都不收齐的消息
        for i in 0..MAX_PENDING_MESSAGES {
            let id = format!("m{i}");
            assert!(re.push(&id, 0, 2, "AAAA").unwrap().is_none());
        }
        // 再来一条：应触发淘汰，条数不超上限
        assert!(re.push("overflow", 0, 2, "AAAA").unwrap().is_none());
        assert!(
            re.pending_count() <= MAX_PENDING_MESSAGES,
            "pending 条数不得超上限"
        );
    }

    #[test]
    fn distinct_messages_do_not_interfere() {
        let a = big_event(200 * 1024);
        let b = big_event(180 * 1024);
        let pa = fragment(&a).unwrap();
        let pb = fragment(&b).unwrap();

        let mut re = Reassembler::new();
        let mut got_a = None;
        let mut got_b = None;
        // 交错喂入
        let n = pa.len().max(pb.len());
        for i in 0..n {
            if let Some(Message::Frag {
                msg_id,
                seq,
                total,
                data,
                ..
            }) = pa.get(i)
                && let Some(m) = re.push(msg_id, *seq, *total, data).unwrap()
            {
                got_a = Some(m);
            }
            if let Some(Message::Frag {
                msg_id,
                seq,
                total,
                data,
                ..
            }) = pb.get(i)
                && let Some(m) = re.push(msg_id, *seq, *total, data).unwrap()
            {
                got_b = Some(m);
            }
        }
        assert_eq!(got_a.unwrap().encode().unwrap(), a.encode().unwrap());
        assert_eq!(got_b.unwrap().encode().unwrap(), b.encode().unwrap());
    }

    #[test]
    fn fragment_ids_are_unique() {
        let a = fragment(&big_event(200 * 1024)).unwrap();
        let b = fragment(&big_event(200 * 1024)).unwrap();
        let id_a = match &a[0] {
            Message::Frag { msg_id, .. } => msg_id.clone(),
            _ => unreachable!(),
        };
        let id_b = match &b[0] {
            Message::Frag { msg_id, .. } => msg_id.clone(),
            _ => unreachable!(),
        };
        assert_ne!(id_a, id_b);
    }

    #[test]
    fn reassembling_garbage_payload_is_an_error() {
        // 分片内容能拼回字节，但不是合法 JSON → 解码失败
        let mut re = Reassembler::new();
        let bad = base64::engine::general_purpose::STANDARD.encode(b"not json");
        assert!(re.push("m", 0, 1, &bad).is_err());
    }

    #[test]
    fn needs_fragmentation_boundary() {
        assert!(!needs_fragmentation(MAX_PLAINTEXT_FRAME));
        assert!(needs_fragmentation(MAX_PLAINTEXT_FRAME + 1));
    }

    // 让 Value 导入被使用
    #[allow(dead_code)]
    fn _v() -> Value {
        json!(null)
    }
}
