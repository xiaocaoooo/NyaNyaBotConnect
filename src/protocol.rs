//! Connect 自有协议的消息层定义。
//!
//! 对应 `.agents/docs/connect-protocol.md` 第 3 节。
//!
//! 分层结构：
//! ```text
//! WebSocket 二进制帧
//!   └─ u32 BE 长度前缀 + Noise 密文
//!        └─ 明文 = UTF-8 JSON（本模块定义的结构）
//! ```
//!
//! 设计约束：
//! - `event` 必须是**已经翻译成 OneBot v11 形状**的事件（见职责边界文档 §4）。
//! - 协议的差异全部封在 Connect 侧，NyaNyaBot 只看到 OneBot 形状。

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 当前协议版本。
pub const PROTOCOL_VERSION: u32 = 1;

/// Noise 单消息明文的硬上限（65535 减去 16 字节 AEAD tag）。
pub const MAX_PLAINTEXT_FRAME: usize = 65519;

/// 分片时每片的建议大小。
///
/// 留足余量给 JSON 外壳（`kind`/`msg_id`/`seq`/`total` 等字段）与 base64 膨胀。
pub const FRAGMENT_CHUNK_SIZE: usize = 16 * 1024;

/// 一条逻辑消息在 Noise 上的最小封装。
///
/// 用 `kind` 作为判别字段；`id` 用于请求/响应关联（单向消息为 `None`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Message {
    /// NyaNyaBot → Connect：下发一次 API 调用。
    Call {
        /// 协议版本，便于将来演进。
        v: u32,
        /// 请求 id，Connect 回复时原样带回。
        id: String,
        /// 目标机器人账号。
        self_id: i64,
        /// OneBot action 名。
        action: String,
        /// OneBot 参数。
        #[serde(default)]
        params: Value,
    },

    /// Connect → NyaNyaBot：API 响应。
    Reply {
        v: u32,
        /// 与对应 `call` 的 `id` 相同。
        id: String,
        /// `"ok"` 或 `"failed"`；业务失败也走这里，不抛传输错误。
        status: String,
        #[serde(default)]
        retcode: i64,
        #[serde(default)]
        msg: String,
        #[serde(default)]
        data: Value,
    },

    /// Connect → NyaNyaBot：事件上报。
    ///
    /// ⚠️ `event` 必须已是 OneBot v11 形状，且带齐下游依赖的字段：
    /// `post_type` / `message_type` / `self_id` / `time` / `user_id`，
    /// 消息事件还需 `group_id` / `message` / `raw_message`(CQ 码) / `real_seq`。
    Event {
        v: u32,
        #[serde(default)]
        self_id: i64,
        event: Value,
    },

    /// 双向控制消息。
    Control {
        v: u32,
        #[serde(default)]
        id: Option<String>,
        op: ControlOp,
        /// `hello` 携带的 bot 列表。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bots: Option<Vec<BotDescriptor>>,
        /// `bye` 的原因。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },

    /// 分片传输。
    ///
    /// 放在消息层之上而不是 Noise 之下：Noise 是「一问一答」语义，
    /// 在它下面拆包需要自行管理 nonce 与重组，容易出错。
    Frag {
        v: u32,
        /// 同一条逻辑消息的所有分片共享。
        msg_id: String,
        seq: u32,
        total: u32,
        /// base64 编码的分片内容。
        data: String,
    },
}

/// 控制消息的操作码。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlOp {
    Ping,
    Pong,
    /// 握手后由 Connect 立即发送，告知自己持有的 bot。
    Hello,
    /// 请求双方执行 Noise rekey。
    Rekey,
    /// 优雅关闭意图。
    Bye,
}

/// `hello` 中携带的 bot 描述。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotDescriptor {
    pub self_id: i64,
    /// 来源协议名，如 `onebot` / `milky` / `satori`。
    pub protocol: String,
    #[serde(default)]
    pub nickname: String,
}

impl Message {
    /// 协议版本字段。
    pub fn version(&self) -> u32 {
        match self {
            Message::Call { v, .. }
            | Message::Reply { v, .. }
            | Message::Event { v, .. }
            | Message::Control { v, .. }
            | Message::Frag { v, .. } => *v,
        }
    }

    /// 序列化成 UTF-8 JSON 字节。
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// 从 UTF-8 JSON 字节反序列化。
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

/// 构造一条 `call` 消息。
pub fn call(
    id: impl Into<String>,
    self_id: i64,
    action: impl Into<String>,
    params: Value,
) -> Message {
    Message::Call {
        v: PROTOCOL_VERSION,
        id: id.into(),
        self_id,
        action: action.into(),
        params,
    }
}

/// 构造一条成功的 `reply`。
pub fn reply_ok(id: impl Into<String>, data: Value) -> Message {
    Message::Reply {
        v: PROTOCOL_VERSION,
        id: id.into(),
        status: "ok".to_string(),
        retcode: 0,
        msg: String::new(),
        data,
    }
}

/// 构造一条失败的 `reply`。
///
/// 业务失败也走这里而不是抛传输错误 —— 与 NyaNyaBot 的 `ApiResponse` 约定一致，
/// 避免调用方要在两种错误形态之间切换。
pub fn reply_err(id: impl Into<String>, retcode: i64, msg: impl Into<String>) -> Message {
    Message::Reply {
        v: PROTOCOL_VERSION,
        id: id.into(),
        status: "failed".to_string(),
        retcode,
        msg: msg.into(),
        data: Value::Null,
    }
}

/// 构造一条 `event` 消息。
pub fn event(self_id: i64, event: Value) -> Message {
    Message::Event {
        v: PROTOCOL_VERSION,
        self_id,
        event,
    }
}

/// 构造一条 `control` 消息。
pub fn control(op: ControlOp) -> Message {
    Message::Control {
        v: PROTOCOL_VERSION,
        id: None,
        op,
        bots: None,
        reason: None,
    }
}

/// 构造 `control/hello`，附带 bot 列表。
pub fn control_hello(bots: Vec<BotDescriptor>) -> Message {
    Message::Control {
        v: PROTOCOL_VERSION,
        id: None,
        op: ControlOp::Hello,
        bots: Some(bots),
        reason: None,
    }
}

/// 构造 `control/bye`。
pub fn control_bye(reason: impl Into<String>) -> Message {
    Message::Control {
        v: PROTOCOL_VERSION,
        id: None,
        op: ControlOp::Bye,
        bots: None,
        reason: Some(reason.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn call_roundtrip() {
        let msg = call("req-1", 10001, "send_group_msg", json!({"group_id": 42}));
        let bytes = msg.encode().expect("encode");
        let back = Message::decode(&bytes).expect("decode");
        match back {
            Message::Call {
                v,
                id,
                self_id,
                action,
                params,
            } => {
                assert_eq!(v, PROTOCOL_VERSION);
                assert_eq!(id, "req-1");
                assert_eq!(self_id, 10001);
                assert_eq!(action, "send_group_msg");
                assert_eq!(params["group_id"], json!(42));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn reply_ok_carries_data() {
        let msg = reply_ok("req-1", json!({"message_id": 999}));
        let bytes = msg.encode().expect("encode");
        // 线上格式必须是扁平的 snake_case
        let as_json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(as_json["kind"], json!("reply"));
        assert_eq!(as_json["status"], json!("ok"));
        assert_eq!(as_json["retcode"], json!(0));
        assert_eq!(as_json["data"]["message_id"], json!(999));
    }

    #[test]
    fn reply_err_is_business_failure_not_transport_error() {
        let msg = reply_err("req-2", -403, "未登录");
        let bytes = msg.encode().expect("encode");
        let back = Message::decode(&bytes).expect("decode");
        match back {
            Message::Reply {
                status,
                retcode,
                msg: m,
                ..
            } => {
                assert_eq!(status, "failed");
                assert_eq!(retcode, -403);
                assert_eq!(m, "未登录");
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn event_carries_onebot_shaped_payload() {
        let ev = json!({
            "post_type": "message",
            "message_type": "group",
            "self_id": 10001,
            "group_id": 42,
            "user_id": 7,
            "raw_message": "[CQ:at,qq=10001] hi",
            "real_seq": 3
        });
        let msg = event(10001, ev.clone());
        let back = Message::decode(&msg.encode().expect("encode")).expect("decode");
        match back {
            Message::Event { self_id, event, .. } => {
                assert_eq!(self_id, 10001);
                // CQ 码字段必须原样保留：query 插件靠它做命令匹配
                assert_eq!(event["raw_message"], json!("[CQ:at,qq=10001] hi"));
                assert_eq!(event["real_seq"], json!(3));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn control_hello_lists_bots() {
        let msg = control_hello(vec![BotDescriptor {
            self_id: 10001,
            protocol: "onebot".into(),
            nickname: "测试机器人".into(),
        }]);
        let back = Message::decode(&msg.encode().expect("encode")).expect("decode");
        match back {
            Message::Control { op, bots, .. } => {
                assert_eq!(op, ControlOp::Hello);
                let bots = bots.expect("bots");
                assert_eq!(bots.len(), 1);
                assert_eq!(bots[0].self_id, 10001);
                assert_eq!(bots[0].protocol, "onebot");
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn control_bye_carries_reason() {
        let msg = control_bye("shutting down");
        let back = Message::decode(&msg.encode().expect("encode")).expect("decode");
        match back {
            Message::Control { op, reason, .. } => {
                assert_eq!(op, ControlOp::Bye);
                assert_eq!(reason.as_deref(), Some("shutting down"));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn frag_roundtrip() {
        let msg = Message::Frag {
            v: PROTOCOL_VERSION,
            msg_id: "m-1".into(),
            seq: 0,
            total: 3,
            data: "aGVsbG8=".into(),
        };
        let back = Message::decode(&msg.encode().expect("encode")).expect("decode");
        match back {
            Message::Frag {
                msg_id, seq, total, ..
            } => {
                assert_eq!(msg_id, "m-1");
                assert_eq!(seq, 0);
                assert_eq!(total, 3);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn unknown_kind_is_rejected() {
        // 未知 kind 必须报错，而不是静默当成某种已知消息
        let raw = br#"{"kind":"totally_unknown","v":1}"#;
        assert!(Message::decode(raw).is_err());
    }
}
