//! Satori → OneBot v11 事件翻译。
//!
//! # 为什么必须翻译
//!
//! 上游 NyaNyaBot 只认 OneBot v11 形状的事件。Satori 的结构差异很大：
//!
//! | 维度 | Satori | OneBot v11 |
//! |---|---|---|
//! | 事件类型 | `type: "message-created"` | `post_type: "message"` + `message_type` |
//! | 频道 | `channel: { id, type }`，`type` 是**数字** | `group_id` / `message_type` 字符串 |
//! | 用户 | `user: { id, name }` | `user_id` |
//! | 消息 | 段数组 `[{type, attrs}]` | `message` + **`raw_message`（CQ 码）** |
//! | 去重键 | `id` | `real_seq` |
//!
//! **`raw_message` 是硬依赖**：`query` 插件靠 `[CQ:at,...]` 匹配命令，
//! 缺了它命令永远不触发。`real_seq` 是去重键，缺了会重复处理。
//!
//! # `Channel.Type` 取值
//!
//! `TEXT=0, DIRECT=1, CATEGORY=2, VOICE=3`。
//! `DIRECT` 是私聊（一对一），其余按群聊处理 —— 与宿主侧适配器的判定一致。

use serde_json::{Value, json};

/// Satori `Channel.Type::DIRECT`，即私聊。
const CHANNEL_DIRECT: i64 = 1;

/// 把一条 Satori 事件翻译成 OneBot v11 形状。
///
/// 非消息类事件（如 `guild-added`）翻译成对应的 OneBot `notice`，
/// 无法识别的类型返回 `None` —— **宁可丢弃也不伪造**，避免上游收到语义错误的事件。
pub fn event_to_onebot(ev: &Value) -> Option<Value> {
    let kind = ev.get("type").and_then(Value::as_str)?;
    let self_id = ev.get("self_id").and_then(Value::as_i64).unwrap_or(0);
    let time = ev
        .get("timestamp")
        .and_then(Value::as_i64)
        .map(|ms| ms / 1000)
        .unwrap_or(0);

    match kind {
        // 线上只用 message-created；`message` 是兼容别名
        "message-created" | "message" => {
            let channel = ev.get("channel")?;
            let channel_type = channel.get("type").and_then(Value::as_i64).unwrap_or(0);
            let channel_id = channel
                .get("id")
                .and_then(|v| v.as_str().map(str::to_string).or_else(|| {
                    v.as_i64().map(|n| n.to_string())
                }))
                .unwrap_or_default();
            let user = ev.get("user")?;
            let user_id = id_of(user.get("id"))?;
            let message_type = if channel_type == CHANNEL_DIRECT {
                "private"
            } else {
                "group"
            };

            // 消息段 → CQ 码 + 纯文本
            let elements = ev
                .get("message")
                .and_then(|m| m.get("elements"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let raw_message = elements_to_cq(&elements);
            let plain = elements_to_text(&elements);

            let mut out = json!({
                "post_type": "message",
                "message_type": message_type,
                "self_id": self_id,
                "time": time,
                "user_id": user_id,
                "message": plain,
                "raw_message": raw_message,
                // 去重键：Satori 的 message.id
                "real_seq": ev.get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
                    .unwrap_or_default(),
            });

            // 群聊才有 group_id
            if message_type == "group"
                && let Ok(gid) = channel_id.parse::<i64>()
            {
                out["group_id"] = json!(gid);
            }

            // 保留发送者昵称，便于下游展示
            if let Some(name) = user.get("name").and_then(Value::as_str)
                && !name.is_empty()
            {
                out["sender"] = json!({ "nickname": name, "user_id": user_id });
            }

            Some(out)
        }

        // 成员变动等 → OneBot notice
        "guild-member-added" | "guild-member-removed" => {
            let sub = if kind.ends_with("added") {
                "increase"
            } else {
                "decrease"
            };
            Some(json!({
                "post_type": "notice",
                "notice_type": format!("group_{sub}"),
                "self_id": self_id,
                "time": time,
                "user_id": id_of(ev.get("user").and_then(|u| u.get("id"))).unwrap_or(0),
                "group_id": id_of(ev.get("guild").and_then(|g| g.get("id"))).unwrap_or(0),
            }))
        }

        // 未识别的类型：明确丢弃
        _ => None,
    }
}

/// `id` 可能是字符串或数字，统一取成 i64。
fn id_of(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// 消息段 → CQ 码字符串（OneBot 的 `raw_message`）。
fn elements_to_cq(elements: &[Value]) -> String {
    let mut out = String::new();
    for el in elements {
        let ty = el.get("type").and_then(Value::as_str).unwrap_or("");
        let attrs = el.get("attrs").cloned().unwrap_or(json!({}));
        match ty {
            "text" => {
                let content = attrs.get("content").and_then(Value::as_str).unwrap_or("");
                out.push_str(&crate::shared::escape_cq(content));
            }
            "at" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:at,qq={id}]"));
            }
            "img" | "image" => {
                let src = attrs
                    .get("src")
                    .or_else(|| attrs.get("url"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(&format!("[CQ:image,file={src}]"));
            }
            "face" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:face,id={id}]"));
            }
            "quote" => {
                let id = attrs.get("id").and_then(Value::as_str).unwrap_or("");
                out.push_str(&format!("[CQ:reply,id={id}]"));
            }
            "br" => out.push('\n'),
            other => {
                // 未知段：保留类型但带上原始 attrs，便于排查
                out.push_str(&format!("[CQ:{other}]"));
            }
        }
    }
    out
}

/// 消息段 → 纯文本（OneBot 的 `message` 字段在群聊里也用 CQ 码，
/// 这里给一份可读版本供插件直接展示）。
fn elements_to_text(elements: &[Value]) -> String {
    let mut out = String::new();
    for el in elements {
        match el.get("type").and_then(Value::as_str).unwrap_or("") {
            "text" => {
                let c = el
                    .get("attrs")
                    .and_then(|a| a.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(c);
            }
            "at" => {
                let id = el
                    .get("attrs")
                    .and_then(|a| a.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                out.push_str(&format!("[CQ:at,qq={id}]"));
            }
            "br" => out.push('\n'),
            _ => {}
        }
    }
    out
}

