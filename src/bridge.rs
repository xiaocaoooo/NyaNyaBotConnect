//! 桥接层：把下游（IM）与上游（NyaNyaBot）对接起来。
//!
//! # 两个方向的职责
//!
//! ```text
//! 下游事件 → 已是 OneBot 形状 → Message::Event  → 上游
//! 上游 Message::Call → downstream.call() → Message::Reply → 上游
//! ```
//!
//! # 为什么单独抽出来
//!
//! 这一层是**纯逻辑**：不碰 socket、不碰 Noise。所有网络细节留在
//! [`crate::downstream`] 与 [`crate::protocol`] 里。这样桥接本身可以直接单测，
//! 不必起真实连接。

use anyhow::Result;
use serde_json::Value;

use crate::downstream::Downstream;
use crate::protocol::{Message, PROTOCOL_VERSION};

/// 把一条下游事件包装成上游的 `Message::Event`。
///
/// 下游实现已保证事件是 OneBot 形状；这里只负责套上协议外壳。
pub fn event_to_upstream(self_id: i64, event: Value) -> Message {
    Message::Event {
        v: PROTOCOL_VERSION,
        self_id,
        event,
    }
}

/// 处理一条上游下发的 `call`，返回要回给上游的 `Message::Reply`。
///
/// 关键约定：
/// - 传输层失败 → `reply_err`（上游能看出「没送到」）
/// - 协议端业务失败 → `reply_ok` 透出原始 body（`status`/`retcode` 已在其中）
///
/// 后者的理由：业务失败（如「未登录」「参数错误」）不是传输问题，上游应原样
/// 看到 `retcode` 才能做正确判断；若当成传输错误，调用方会误以为需要重试。
pub async fn handle_upstream_call(
    downstream: &dyn Downstream,
    id: String,
    self_id: i64,
    action: &str,
    params: Value,
) -> Message {
    match downstream.call(self_id, action, params).await {
        Ok(value) => {
            // 下游返回的已是 {"status","retcode","data"} 形状，直接透出
            let status = value
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("ok")
                .to_string();
            let retcode = value.get("retcode").and_then(Value::as_i64).unwrap_or(0);
            let msg = value
                .get("msg")
                .or_else(|| value.get("message"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let data = value.get("data").cloned().unwrap_or(Value::Null);
            Message::Reply {
                v: PROTOCOL_VERSION,
                id,
                status,
                retcode,
                msg,
                data,
            }
        }
        Err(err) => Message::Reply {
            v: PROTOCOL_VERSION,
            id,
            status: "failed".to_string(),
            retcode: -1,
            msg: err.to_string(),
            data: Value::Null,
        },
    }
}

/// 从下游取出当前 bot 列表，构造成 `control/hello`。
pub fn hello_from_downstream(downstream: &dyn Downstream) -> Message {
    let bots = downstream
        .bot_ids()
        .into_iter()
        .map(|self_id| crate::protocol::BotDescriptor {
            self_id,
            protocol: downstream.kind().as_str().to_string(),
            nickname: String::new(),
        })
        .collect();
    crate::protocol::control_hello(bots)
}

/// 便捷：把一个 `Result<Value>` 归一化成 `Message::Reply`（供测试与非 Downstream 场景）。
pub fn reply_from_result(id: String, result: Result<Value>) -> Message {
    match result {
        Ok(value) => {
            let status = value
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("ok")
                .to_string();
            let retcode = value.get("retcode").and_then(Value::as_i64).unwrap_or(0);
            let msg = value
                .get("msg")
                .or_else(|| value.get("message"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            Message::Reply {
                v: PROTOCOL_VERSION,
                id,
                status,
                retcode,
                msg,
                data: value.get("data").cloned().unwrap_or(Value::Null),
            }
        }
        Err(err) => Message::Reply {
            v: PROTOCOL_VERSION,
            id,
            status: "failed".to_string(),
            retcode: -1,
            msg: err.to_string(),
            data: Value::Null,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downstream::{DownstreamKind, EventSink};
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::Arc;

    struct FakeDownstream {
        kind: DownstreamKind,
        bots: Vec<i64>,
        reply: Result<Value>,
    }

    #[async_trait]
    impl Downstream for FakeDownstream {
        fn kind(&self) -> DownstreamKind {
            self.kind
        }
        fn bot_ids(&self) -> Vec<i64> {
            self.bots.clone()
        }
        async fn call(&self, _s: i64, _a: &str, _p: Value) -> Result<Value> {
            match &self.reply {
                Ok(v) => Ok(v.clone()),
                Err(e) => Err(anyhow::anyhow!("{e}")),
            }
        }
    }

    #[tokio::test]
    async fn business_failure_is_passed_through_not_treated_as_transport_error() {
        let d = FakeDownstream {
            kind: DownstreamKind::OneBot,
            bots: vec![10001],
            reply: Ok(json!({"status":"failed","retcode":-403,"msg":"not logged in"})),
        };
        let reply = handle_upstream_call(&d, "r1".into(), 10001, "send_msg", json!({})).await;
        match reply {
            Message::Reply {
                status,
                retcode,
                msg,
                ..
            } => {
                assert_eq!(status, "failed");
                assert_eq!(retcode, -403);
                assert_eq!(msg, "not logged in");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn transport_error_becomes_failed_reply() {
        let d = FakeDownstream {
            kind: DownstreamKind::OneBot,
            bots: vec![],
            reply: Err(anyhow::anyhow!("connection refused")),
        };
        let reply = handle_upstream_call(&d, "r2".into(), 0, "send_msg", json!({})).await;
        match reply {
            Message::Reply {
                status,
                retcode,
                msg,
                ..
            } => {
                assert_eq!(status, "failed");
                assert_eq!(retcode, -1);
                assert!(msg.contains("connection refused"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn hello_lists_downstream_bots() {
        let d = FakeDownstream {
            kind: DownstreamKind::OneBot,
            bots: vec![10001, 20002],
            reply: Ok(json!({})),
        };
        let msg = hello_from_downstream(&d);
        match msg {
            Message::Control { bots, .. } => {
                let bots = bots.expect("bots");
                assert_eq!(bots.len(), 2);
                assert_eq!(bots[1].self_id, 20002);
                assert_eq!(bots[0].protocol, "onebot");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn event_wrapping_preserves_payload() {
        let ev = json!({"post_type":"message","raw_message":"[CQ:at,qq=1] hi","real_seq":9});
        let msg = event_to_upstream(10001, ev.clone());
        match msg {
            Message::Event { self_id, event, .. } => {
                assert_eq!(self_id, 10001);
                assert_eq!(event["raw_message"], json!("[CQ:at,qq=1] hi"));
                assert_eq!(event["real_seq"], json!(9));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    // ---- reply_from_result（便捷构造器）----

    #[test]
    fn reply_from_result_ok_extracts_fields() {
        let v = json!({"status":"ok","retcode":0,"msg":"done","data":{"x":1}});
        let reply = reply_from_result("r1".into(), Ok(v));
        match reply {
            Message::Reply {
                id,
                status,
                retcode,
                msg,
                data,
                ..
            } => {
                assert_eq!(id, "r1");
                assert_eq!(status, "ok");
                assert_eq!(retcode, 0);
                assert_eq!(msg, "done");
                assert_eq!(data["x"], json!(1));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn reply_from_result_failed_extracts_fields() {
        let v = json!({"status":"failed","retcode":-403,"msg":"denied","data":null});
        let reply = reply_from_result("r2".into(), Ok(v));
        match reply {
            Message::Reply {
                status,
                retcode,
                msg,
                ..
            } => {
                assert_eq!(status, "failed");
                assert_eq!(retcode, -403);
                assert_eq!(msg, "denied");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn reply_from_result_err_becomes_transport_failure() {
        let reply = reply_from_result("r3".into(), Err(anyhow::anyhow!("network unreachable")));
        match reply {
            Message::Reply {
                status,
                retcode,
                msg,
                ..
            } => {
                assert_eq!(status, "failed");
                assert_eq!(retcode, -1);
                assert!(msg.contains("network unreachable"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn reply_from_result_null_data_stays_null() {
        let v = json!({"status":"ok","retcode":0});
        let reply = reply_from_result("r4".into(), Ok(v));
        match reply {
            Message::Reply { data, .. } => assert!(data.is_null()),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn reply_from_result_message_alias_accepted() {
        // 部分实现用 "message" 而非 "msg"
        let v = json!({"status":"ok","retcode":0,"message":"via message key"});
        let reply = reply_from_result("r5".into(), Ok(v));
        match reply {
            Message::Reply { msg, .. } => assert_eq!(msg, "via message key"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    // 让 EventSink 类型被引用，避免 unused import（真实场景由 downstream.spawn 使用）
    #[allow(dead_code)]
    fn _uses_sink(s: EventSink) {
        let _ = s;
        let _ = Arc::strong_count(&s);
    }
}
